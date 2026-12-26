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
//! `split_deferred_filter.go`: the child deletes the records outside its hash
//! range once the split completes, through its log, in steps, and until then
//! its reads and its own writes skip them.

use std::rc::Rc;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use buffa::MessageView;
use buffa::encoding::{Tag, WireType, decode_varint, skip_field};
use oxia_key::INTERNAL_KEY_PREFIX;
use oxia_key::hash::xxh332;
use oxia_proto::io::oxia::proto::v1::{GetRequestView, GetResponse, HashRange};
use oxia_proto::proto::{SplitFilterRequestView, StorageEntryView};
use roble::Fs;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::indexes::keys::index_key;
use crate::kvstore::{Comparison, GetBuf, IteratorOpts, KeyIter, Kv, WriteBatch};
use crate::notifications::Notifications;
use crate::split::filter::SPLIT_FILTER_KEY;
use crate::split::notifications::{
    INHERITED_NOTIFICATIONS_KEY, put_inherited_notifications, split_notifications_range, with_split,
};
use crate::{Db, DbError, UpdateCallback, decode_entry, put_internal, set_found, set_not_found};

pub(crate) const DEFERRED_SPLIT_FILTER_KEY: &[u8] = b"__oxia/split-deferred-filter";

pub(super) const PARTITION_KEY_FIELD: u32 = 8;

/// The filter of a split child seeded with all the data of its parent, in the
/// parent's term `parent_term`, as Go's `DeferredSplitFilter`: the child
/// keeps the records whose hash is in `[min_hash, max_hash]`, and deletes the
/// others once the split completes, through its log, in steps (see
/// `SplitFilterRequest`). Until then:
///
/// - The child applies the entries of its parent, of the terms up to
///   `parent_term`, as the parent applied them (see
///   [`Db::process_split_parent_write`]): their outcome, such as the version
///   ids they assign, can depend on the records of the other child.
/// - Its reads skip the records it doesn't keep, and so do the writes of its
///   own terms, for which the records don't exist: they drop one they find.
///
/// `cursor` is where the next step starts, as a key of the store (see
/// [`Kv::scan`]): the child keeps all the records before it. It is recorded in
/// JSON, with Go's field names, and the cursor in base64, as Go encodes bytes.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct DeferredSplitFilter {
    /// The first hash of the child's range.
    pub min_hash: u32,
    /// The last hash of the child's range, included.
    pub max_hash: u32,
    /// The term of the parent when it sent the snapshot.
    pub parent_term: i64,
    /// Where the next step starts, or empty for the first record.
    #[serde(
        skip_serializing_if = "Vec::is_empty",
        serialize_with = "to_base64",
        deserialize_with = "from_base64"
    )]
    pub cursor: Vec<u8>,
}

fn to_base64<S: Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&STANDARD.encode(bytes))
}

fn from_base64<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<u8>, D::Error> {
    let encoded = Option::<String>::deserialize(deserializer)?;
    encoded
        .map_or(Ok(Vec::new()), |encoded| STANDARD.decode(encoded))
        .map_err(serde::de::Error::custom)
}

impl DeferredSplitFilter {
    /// Whether the child keeps the record at `key`, whose entry is `entry`, as
    /// Go's `keeps`: the hash of its partition key places it, if it has one, or
    /// the hash of its key. An internal key, such as the key of a session, is
    /// no record, and is kept.
    #[must_use]
    pub fn keeps(&self, key: &[u8], entry: &StorageEntryView<'_>) -> bool {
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

    /// The child's hash range.
    #[must_use]
    pub fn hash_range(&self) -> HashRange {
        HashRange {
            min: self.min_hash,
            max: self.max_hash,
            ..HashRange::default()
        }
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
    /// filtered snapshot, has the [`crate::SplitFilter`] of that split, which
    /// the child drops: it gets no entry of the terms that it covers.
    ///
    /// The child also records the notifications that it delivers of the
    /// batches it inherits, with the range of the parent, `parent_hash_range`,
    /// if known.
    pub async fn set_deferred_split_filter(
        &self,
        filter: DeferredSplitFilter,
        parent_hash_range: Option<&HashRange>,
        timestamp: u64,
    ) -> Result<(), DbError> {
        let (min_hash, max_hash) =
            split_notifications_range(&filter.hash_range(), parent_hash_range);
        let inherited = with_split(&self.inherited_notifications.borrow(), min_hash, max_hash);
        let mut batch = self.kv.write_batch();
        put_deferred_split_filter(&mut batch, &filter, timestamp)?;
        put_inherited_notifications(&mut batch, &inherited, timestamp)?;
        batch.delete(SPLIT_FILTER_KEY)?;
        batch.commit().await?;
        self.kv.flush().await?;
        self.deferred_split_filter.replace(Some(Rc::new(filter)));
        self.inherited_notifications.replace(inherited);
        self.split_filter.set(None);
        Ok(())
    }

    /// The deferred filter of a split child that still holds records outside
    /// its hash range, if any, as Go's `DeferredSplitFilter`.
    pub fn deferred_split_filter(&self) -> Option<Rc<DeferredSplitFilter>> {
        self.deferred_split_filter.borrow().clone()
    }

    /// Applies a write request of the parent of a split child as the parent
    /// applied it, with the records of the other child, as Go's
    /// `ProcessSplitParentWrite` (see [`DeferredSplitFilter`]). As
    /// [`Db::process_write`] otherwise.
    pub async fn process_split_parent_write(
        &self,
        request: oxia_proto::io::oxia::proto::v1::WriteRequestView<'_>,
        commit_offset: i64,
        timestamp: u64,
        callback: &mut impl UpdateCallback,
        response: &mut oxia_proto::io::oxia::proto::v1::WriteResponse,
    ) -> Result<(), DbError> {
        self.write_with_filter(request, commit_offset, timestamp, callback, response, None)
            .await
    }

    pub(crate) async fn apply_split_filter(
        &self,
        batch: &mut WriteBatch<'_, F>,
        step: &SplitFilterRequestView<'_>,
        callback: &mut impl UpdateCallback,
        dropped: &mut Notifications,
        timestamp: u64,
    ) -> Result<Option<DeferredSplitFilter>, DbError> {
        let Some(filter) = self.deferred_split_filter() else {
            return Ok(None);
        };
        let max_records = step.max_records.max(1);
        let (mut records, mut size) = (0u32, 0u64);
        let mut drop = Vec::new();
        let next = self
            .kv
            .scan::<DbError>(&filter.cursor, |key, value| {
                records += 1;
                size += value.len() as u64;
                if !filter.keeps_value(key, value) {
                    drop.push((key.to_vec(), value.to_vec()));
                }
                Ok(records < max_records
                    && (step.max_bytes == 0 || size < u64::from(step.max_bytes)))
            })
            .await?;
        let features = self.features.get();
        for (key, value) in &drop {
            if let Ok(entry) = StorageEntryView::decode_view(value) {
                callback
                    .on_delete(batch, dropped, key, &entry, features)
                    .await?;
            }
            batch.delete(key)?;
        }
        let Some(next) = next else {
            batch.delete(DEFERRED_SPLIT_FILTER_KEY)?;
            return Ok(None);
        };
        let updated = DeferredSplitFilter {
            cursor: next,
            ..(*filter).clone()
        };
        put_deferred_split_filter(batch, &updated, timestamp)?;
        Ok(Some(updated))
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
                .get(request.key, comparison, IteratorOpts::NO_INTERNAL_KEYS, buf)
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
        &mut buffa::SizeCache::new(),
        DEFERRED_SPLIT_FILTER_KEY,
        &value,
        timestamp,
    )
}

/// The records of a list or a range scan on a split child that holds records
/// it doesn't keep, as Go's `keptRecordsIterator`: it skips those, but for
/// the internal keys. On any other shard, it has no filter, and skips none. A
/// method that moves it returns whether it is on a record.
#[derive(Debug)]
pub struct KeptRecordsIter<F: Fs> {
    it: KeyIter<F>,
    filter: Option<Rc<DeferredSplitFilter>>,
}

impl<F: Fs> KeptRecordsIter<F> {
    pub(crate) async fn try_new(
        it: KeyIter<F>,
        filter: Option<Rc<DeferredSplitFilter>>,
    ) -> Result<Self, DbError> {
        let mut kept = KeptRecordsIter { it, filter };
        kept.skip(true).await?;
        Ok(kept)
    }

    async fn skip(&mut self, forward: bool) -> Result<bool, DbError> {
        let Some(filter) = &self.filter else {
            return Ok(self.it.is_valid());
        };
        while self.it.is_valid() {
            if filter.keeps_value(self.it.key(), self.it.value()) {
                return Ok(true);
            }
            if forward {
                self.it.next().await?;
            } else {
                self.it.prev().await?;
            }
        }
        Ok(false)
    }

    /// Whether it is on a record.
    #[must_use]
    pub fn is_valid(&self) -> bool {
        self.it.is_valid()
    }

    /// The key of the record it is on.
    #[must_use]
    pub fn key(&self) -> &[u8] {
        self.it.key()
    }

    /// The value of the record it is on.
    #[must_use]
    pub fn value(&self) -> &[u8] {
        self.it.value()
    }

    /// Moves to the next record.
    pub async fn next(&mut self) -> Result<bool, DbError> {
        self.it.next().await?;
        self.skip(true).await
    }

    /// Moves to the previous record.
    pub async fn prev(&mut self) -> Result<bool, DbError> {
        self.it.prev().await?;
        self.skip(false).await
    }

    /// Moves to the first record at or after `key`.
    pub async fn seek_ge(&mut self, key: &[u8]) -> Result<bool, DbError> {
        self.it.seek_ge(key).await?;
        self.skip(true).await
    }

    /// Moves to the last record before `key`.
    pub async fn seek_lt(&mut self, key: &[u8]) -> Result<bool, DbError> {
        self.it.seek_lt(key).await?;
        self.skip(false).await
    }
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
            IteratorOpts::NO_INTERNAL_KEYS,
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

pub(crate) async fn read_inherited_notifications<F: Fs>(
    kv: &Kv<F>,
    buf: &mut GetBuf,
) -> Result<crate::split::notifications::InheritedNotifications, DbError> {
    let found = kv
        .get(
            INHERITED_NOTIFICATIONS_KEY,
            Comparison::Equal,
            IteratorOpts::NO_INTERNAL_KEYS,
            buf,
        )
        .await?;
    if !found {
        return Ok(Vec::new());
    }
    let entry = decode_entry(INHERITED_NOTIFICATIONS_KEY, buf.value())?;
    serde_json::from_slice::<Option<_>>(entry.value)
        .map(Option::unwrap_or_default)
        .map_err(DbError::InvalidInheritedNotifications)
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
