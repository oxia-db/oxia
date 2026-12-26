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

//! The reads, but for those through a secondary index (`sec_indexes`).

use std::time::Instant;

use oxia_proto::io::oxia::proto::v1::{
    GetRequestView, GetResponse, KeyComparisonType, ListRequestView, RangeScanRequestView,
};
use oxia_proto::replication::Feature;
use roble::Fs;

use super::inner::Inner;
use super::iter::{ListIter, PrefixIter, RangeScanIter, skip_records};
use super::records::{add_one, decode_entry, set_found, set_not_found};
use crate::kvstore::{Comparison, GetBuf, IteratorConfig};
use crate::notifications::Cursor;
use crate::{DbError, DbReader, NotificationBatches, SequenceUpdates, sequences, split};

impl<F: Fs> Inner<F> {
    /// Reads the record that `request` asks for, and writes it to `response`:
    /// its version, its value if the request asks for it, and its key unless
    /// the comparison is EQUAL. The read leaves out the internal keys, but for
    /// EQUAL and the exact match of FLOOR (see [`Kv::get`]). `buf` is its
    /// working space.
    ///
    /// [`Kv::get`]: crate::kvstore::Kv::get
    pub(crate) async fn get(
        &self,
        request: &GetRequestView<'_>,
        buf: &mut GetBuf,
        response: &mut GetResponse,
    ) -> Result<(), DbError> {
        let _timer = self.metrics.get_latency.timer();
        self.metrics.gets.inc();
        add_one(&self.read_ops_total);
        self.get_record(request, buf, response).await
    }

    async fn get_record(
        &self,
        request: &GetRequestView<'_>,
        buf: &mut GetBuf,
        response: &mut GetResponse,
    ) -> Result<(), DbError> {
        let comparison = match request.comparison_type.as_known() {
            Some(KeyComparisonType::EQUAL) => Comparison::Equal,
            Some(KeyComparisonType::FLOOR) => Comparison::Floor,
            Some(KeyComparisonType::CEILING) => Comparison::Ceiling,
            Some(KeyComparisonType::LOWER) => Comparison::Lower,
            Some(KeyComparisonType::HIGHER) => Comparison::Higher,
            None => {
                return Err(DbError::UnsupportedComparison(
                    request.comparison_type.to_i32(),
                ));
            }
        };
        if let Some(filter) = self.deferred_split_filter() {
            return self
                .get_kept(request, comparison, &filter, buf, response)
                .await;
        }
        if !self
            .kv
            .get(
                request.key,
                comparison,
                IteratorConfig::NO_INTERNAL_KEYS,
                buf,
            )
            .await?
        {
            set_not_found(response, None, None);
            return Ok(());
        }
        let entry = decode_entry(buf.key(), buf.value())?;
        let key = (comparison != Comparison::Equal).then_some(buf.key());
        set_found(response, key, None, &entry, request.include_value);
        Ok(())
    }

    /// Whether a list or a range scan includes the end of its range when its request asks for it.
    pub(crate) fn has_inclusive_ends(&self) -> bool {
        self.features
            .get()
            .contains(Feature::FEATURE_RANGE_END_INCLUSIVE)
    }
}

impl<F: Fs> DbReader<F> {
    /// The records that `request` lists by their keys, whatever index it names, positioned on
    /// the first. A split child that holds records it doesn't keep skips them, as of its filter
    /// when the list starts.
    pub(crate) async fn list_records(
        &self,
        request: &ListRequestView<'_>,
    ) -> Result<ListIter<F>, DbError> {
        self.inner.metrics.lists.inc();
        let (start, end) = (request.start_inclusive, request.end_exclusive);
        let config = IteratorConfig {
            include_internal_keys: request.include_internal_keys,
            include_upper_bound: request.end_inclusive,
        };
        self.kept_records(start, end, config).await
    }

    /// The records that `request` scans by their keys, as [`list_records`](Self::list_records)
    /// lists them.
    pub(crate) async fn scan_records(
        &self,
        request: &RangeScanRequestView<'_>,
    ) -> Result<RangeScanIter<F>, DbError> {
        self.inner.metrics.range_scans.inc();
        let (start, end) = (request.start_inclusive, request.end_exclusive);
        let config = IteratorConfig {
            include_internal_keys: request.include_internal_keys,
            include_upper_bound: request.end_inclusive,
        };
        Ok(RangeScanIter {
            it: self.kept_records(start, end, config).await?,
            // Unset is true: the clients that don't know the field want them
            include_values: request.include_values.unwrap_or(true),
        })
    }

    async fn kept_records(
        &self,
        start: &[u8],
        end: &[u8],
        mut config: IteratorConfig,
    ) -> Result<ListIter<F>, DbError> {
        let inner = &self.inner;
        add_one(&inner.read_ops_total);
        config.include_upper_bound &= inner.has_inclusive_ends();
        let filter = inner.deferred_split_filter();
        let mut it = inner.kv.range_scan(start, end, config).await?;
        skip_records(&mut it, filter.as_deref()).await?;
        Ok(ListIter {
            db: self.clone(),
            it,
            filter,
            end_inclusive: config.include_upper_bound,
            made_at: Instant::now(),
        })
    }

    /// The keys that start with `prefix` and sort before `end`, or all of
    /// them if `end` is empty, internal keys included, as the store holds them
    /// now, with the record of any key at the same point in time. The iterator
    /// is positioned with `seek_ge` or `seek_lt`.
    pub(crate) fn key_prefix_iterator(
        &self,
        prefix: &[u8],
        end: &[u8],
    ) -> Result<PrefixIter<F>, DbError> {
        Ok(PrefixIter {
            db: self.clone(),
            it: self.inner.kv.key_prefix_iterator(prefix, end)?,
            kept: None,
            listed_at: None,
        })
    }

    /// The iterator of [`key_prefix_iterator`](Self::key_prefix_iterator), for
    /// the list of an index, as Go's `ListPrefix`: it counts as a read and as
    /// a list, whose latency it records once dropped.
    pub(crate) fn list_prefix(&self, prefix: &[u8], end: &[u8]) -> Result<PrefixIter<F>, DbError> {
        self.inner.metrics.lists.inc();
        add_one(&self.inner.read_ops_total);
        let mut it = self.key_prefix_iterator(prefix, end)?;
        it.listed_at = Some(Instant::now());
        Ok(it)
    }
}

impl<F: Fs> Inner<F> {
    /// The last key of `sequence`, as Go's `GetSequenceUpdates`: the one that the database holds,
    /// if any, then the key of every write that commits one.
    pub(super) async fn sequence_updates(
        &self,
        sequence: &[u8],
    ) -> Result<SequenceUpdates, DbError> {
        self.metrics.sequence_updates.inc();
        // Registered before the read, as in Go: a write that commits during
        // the read gives its key, which the read's doesn't override
        let updates = self.sequence_waiters.register(sequence);
        let mut key = Vec::new();
        if sequences::read_last_key(&self.kv, sequence, &mut key).await? {
            updates.offer_read(&key);
        }
        Ok(updates)
    }

    /// Reads into `batches` the next batches of `cursor`, at most 100, and
    /// moves it past them, once it waited for the first one, as Go's
    /// `ReadNextNotifications` reads once it waited.
    ///
    /// Returns `false`, without any batch, when the database retains none from
    /// there on, e.g. as the retention deleted them, after moving the cursor
    /// past the last batch committed: the reader waits for the next one,
    /// rather than reading again at once, busy-spinning.
    ///
    /// Fails with [`DbError::NotificationsTrimmed`] if the retention deleted
    /// batches from there on that the read would skip.
    pub(crate) async fn read_next_notifications(
        &self,
        cursor: &mut Cursor,
        batches: &mut NotificationBatches,
    ) -> Result<bool, DbError> {
        let read = self
            .notifications_tracker
            .read_next(&self.kv, cursor, batches)
            .await?;
        let inherited = self.inherited_notifications.borrow().clone();
        split::notifications::filter(&inherited, batches)?;
        Ok(read)
    }
}
