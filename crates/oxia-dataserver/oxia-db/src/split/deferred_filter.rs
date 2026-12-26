// Copyright 2026 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The filter of a split child seeded with all the data of its parent, from
//! `split_deferred_filter.go`: the child holds the records outside its hash
//! range, which its reads and its own writes skip.

use std::rc::Rc;

use buffa::encoding::{Tag, WireType, decode_varint, skip_field};
use buffa::{MessageView, SizeCache};
use oxia_key::INTERNAL_KEY_PREFIX;
use oxia_key::hash::xxh332;
use oxia_proto::io::oxia::proto::v1::{GetRequestView, GetResponse};
use oxia_proto::proto::StorageEntryView;
use roble::Fs;
use serde::{Deserialize, Serialize};

use super::filter::SPLIT_FILTER_KEY;
use crate::db::{Inner, decode_entry, put_internal, set_found, set_not_found};
use crate::kvstore::{Comparison, GetBuf, IteratorConfig, Kv, WriteBatch};
use crate::sec_indexes::keys::index_key;
use crate::{Db, DbError};

pub(crate) const DEFERRED_SPLIT_FILTER_KEY: &[u8] = b"__oxia/split-deferred-filter";

pub(super) const PARTITION_KEY_FIELD: u32 = 8;

/// The filter of a split child seeded with all the data of its parent, in the parent's term
/// `parent_term`, as Go's `DeferredSplitFilter`: the child keeps the records whose hash is in
/// `[min_hash, max_hash]`. It holds the others too, and records the filter in JSON, with Go's field
/// names:
///
/// - The child applies the entries of its parent, of the terms up to
///   `parent_term`, as the parent applied them, as Go's
///   `ProcessSplitParentWrite`: their outcome, such as the version
///   ids they assign, can depend on the records of the other child.
/// - Its reads skip the records it doesn't keep, and so do the writes of its
///   own terms, for which the records don't exist: they drop one they find.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub(crate) struct DeferredSplitFilter {
    /// The first hash of the child's range.
    pub min_hash: u32,
    /// The last hash of the child's range, included.
    pub max_hash: u32,
    /// The term of the parent when it sent the snapshot.
    pub parent_term: i64,
}

impl DeferredSplitFilter {
    /// Whether the child keeps the record at `key`, whose entry is `entry`, as
    /// Go's `keeps`: the hash of its partition key places it, if it has one, or
    /// the hash of its key. An internal key, such as the key of a session, is
    /// no record, and is kept.
    pub(crate) fn keeps(&self, key: &[u8], entry: &StorageEntryView<'_>) -> bool {
        if key.starts_with(INTERNAL_KEY_PREFIX) {
            return true;
        }
        self.keeps_hash(xxh332(entry.partition_key.unwrap_or(key)))
    }

    fn keeps_hash(&self, hash: u32) -> bool {
        hash >= self.min_hash && hash <= self.max_hash
    }

    pub(crate) fn keeps_value(&self, key: &[u8], value: &[u8]) -> bool {
        if key.starts_with(INTERNAL_KEY_PREFIX) {
            return true;
        }
        self.keeps_hash(xxh332(entry_partition_key(value).unwrap_or(key)))
    }
}

pub(crate) fn entry_partition_key(mut entry: &[u8]) -> Option<&[u8]> {
    let mut partition_key = None;
    while !entry.is_empty() {
        let tag = Tag::decode(&mut entry).ok()?;
        if tag.field_number() == PARTITION_KEY_FIELD && tag.wire_type() == WireType::LengthDelimited
        {
            let len = usize::try_from(decode_varint(&mut entry).ok()?).ok()?;
            if len > entry.len() {
                return None;
            }
            let (value, rest) = entry.split_at(len);
            partition_key = Some(value);
            entry = rest;
            continue;
        }
        skip_field(tag, &mut entry).ok()?;
    }
    partition_key
}

impl<F: Fs> Db<F> {
    /// Records the deferred filter of a split child seeded with a snapshot of
    /// its parent, at `timestamp`, as Go's `SetDeferredSplitFilter`, and
    /// flushes the database, which runs without the store's log: once the
    /// child acknowledges the snapshot, the parent doesn't send it again. A
    /// parent that is itself the child of an earlier split, seeded with a
    /// filtered snapshot, has the [`SplitFilter`](super::filter::SplitFilter) of that split, which
    /// the child drops: it gets no entry of the terms that it covers.
    pub(crate) async fn set_deferred_split_filter(
        &mut self,
        filter: DeferredSplitFilter,
        timestamp: u64,
    ) -> Result<(), DbError> {
        let inner = &self.reader.inner;
        let mut batch = inner.kv.write_batch();
        put_deferred_split_filter(&mut batch, &filter, timestamp)?;
        batch.delete(SPLIT_FILTER_KEY)?;
        batch.commit().await?;
        inner.kv.flush().await?;
        inner.deferred_split_filter.replace(Some(Rc::new(filter)));
        self.split_filter = None;
        Ok(())
    }
}

impl<F: Fs> Inner<F> {
    /// The deferred filter of a split child that still holds records outside
    /// its hash range, if any, as Go's `DeferredSplitFilter`.
    pub(crate) fn deferred_split_filter(&self) -> Option<Rc<DeferredSplitFilter>> {
        self.deferred_split_filter.borrow().clone()
    }

    pub(crate) async fn get_kept(
        &self,
        request: &GetRequestView<'_>,
        comparison: Comparison,
        filter: &DeferredSplitFilter,
        buf: &mut GetBuf,
        response: &mut GetResponse,
    ) -> Result<(), DbError> {
        if comparison == Comparison::Equal {
            let found = self
                .kv
                .get(
                    request.key,
                    comparison,
                    IteratorConfig::NO_INTERNAL_KEYS,
                    buf,
                )
                .await?;
            if !found || !filter.keeps_value(buf.key(), buf.value()) {
                set_not_found(response, None, None);
                return Ok(());
            }
            let entry = decode_entry(buf.key(), buf.value())?;
            set_found(response, None, None, &entry, request.include_value);
            return Ok(());
        }
        let backward = matches!(comparison, Comparison::Floor | Comparison::Lower);
        let mut it = self.kv.seek(request.key, comparison).await?;
        while it.is_valid() {
            if filter.keeps_value(it.key(), it.value()) {
                let entry = decode_entry(it.key(), it.value())?;
                set_found(
                    response,
                    Some(it.key()),
                    None,
                    &entry,
                    request.include_value,
                );
                return Ok(());
            }
            if backward {
                it.prev().await?;
            } else {
                it.next().await?;
            }
        }
        set_not_found(response, None, None);
        Ok(())
    }
}

fn put_deferred_split_filter<F: Fs>(
    batch: &mut WriteBatch<'_, F>,
    filter: &DeferredSplitFilter,
    timestamp: u64,
) -> Result<(), DbError> {
    let value = serde_json::to_vec(filter).expect("integers and a string serialize");
    put_internal(
        batch,
        &mut SizeCache::new(),
        DEFERRED_SPLIT_FILTER_KEY,
        &value,
        timestamp,
    )
}

pub(crate) fn keeps_index_entry(
    filter: &DeferredSplitFilter,
    index_key_bytes: &[u8],
    primary_key: &[u8],
    value: Option<&[u8]>,
) -> bool {
    let Some(value) = value else {
        return false;
    };
    let kept = filter.keeps_value(primary_key, value);
    let entry = match StorageEntryView::decode_view(value) {
        Ok(entry) if kept => entry,
        _ => return kept,
    };
    let mut buf = Vec::new();
    entry.secondary_indexes.iter().any(|index| {
        index_key(primary_key, index, &mut buf);
        buf == index_key_bytes
    })
}

pub(crate) async fn read_deferred_split_filter<F: Fs>(
    kv: &Kv<F>,
    buf: &mut GetBuf,
) -> Result<Option<DeferredSplitFilter>, DbError> {
    let found = kv
        .get(
            DEFERRED_SPLIT_FILTER_KEY,
            Comparison::Equal,
            IteratorConfig::NO_INTERNAL_KEYS,
            buf,
        )
        .await?;
    if !found {
        return Ok(None);
    }
    let entry = decode_entry(DEFERRED_SPLIT_FILTER_KEY, buf.value())?;
    serde_json::from_slice(entry.value)
        .map(Some)
        .map_err(DbError::InvalidDeferredSplitFilter)
}

// Its tests, whose helpers the tests of other modules use
#[cfg(any(test, feature = "test-util"))]
#[allow(
    missing_docs,
    missing_debug_implementations,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::must_use_candidate,
    clippy::return_self_not_must_use,
    clippy::new_without_default
)]
#[cfg_attr(
    not(test),
    allow(dead_code, unused_imports, clippy::all, clippy::pedantic)
)]
#[path = "../test/split/deferred_filter/mod.rs"]
pub mod tests;
