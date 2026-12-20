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

use std::rc::Rc;

use oxia_common::metric::LatencyHistogram;
use oxia_proto::io::oxia::proto::v1::{
    GetRequestView, GetResponse, KeyComparisonType, ListRequestView, RangeScanRequestView,
};
use oxia_runtime::{Instant, Runtime};
use roble::Fs;

use super::db::{COMMIT_OFFSET_KEY, Db, INVALID_OFFSET};
use super::error::DbError;
use super::iter::{ListIter, ListPrefixIter, PrefixIter, RangeScanIter};
use super::records::{add_one, decode_entry, read_number, set_found, set_not_found};
use crate::db::kvstore::{Comparison, GetBuf, IteratorOpts, Snapshot};
use crate::db::{
    KeptRecordsIter, NotificationBatches, NotificationsReader, SequenceWaiter, sequences,
    split_notifications,
};

impl<F: Fs> Db<F> {
    /// Reads the record that `request` asks for, and writes it to `response`:
    /// its version, its value if the request asks for it, and its key unless
    /// the comparison is EQUAL. The read leaves out the internal keys, but for
    /// EQUAL and the exact match of FLOOR (see [`Kv::get`]). `buf` is its
    /// working space.
    ///
    /// [`Kv::get`]: crate::db::kvstore::Kv::get
    pub async fn get(
        &self,
        request: &GetRequestView<'_>,
        buf: &mut GetBuf,
        response: &mut GetResponse,
    ) -> Result<(), DbError> {
        let _timer = self.get_latency_histo.timer();
        self.get_counter.inc();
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
            .get(request.key, comparison, IteratorOpts::NO_INTERNAL_KEYS, buf)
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

    /// The keys that `request` lists, with their values, positioned on the
    /// first. A split child that holds records it doesn't keep skips them.
    pub async fn list(&self, request: &ListRequestView<'_>) -> Result<ListIter<F>, DbError> {
        self.list_counter.inc();
        add_one(&self.read_ops_total);
        let opts = IteratorOpts {
            include_internal_keys: request.include_internal_keys,
            include_upper_bound: request.end_inclusive,
        };
        let filter = self.deferred_split_filter();
        let it = self
            .kv
            .range_scan(request.start_inclusive, request.end_exclusive, opts)
            .await?;
        Ok(ListIter {
            it: KeptRecordsIter::try_new(it, filter).await?,
            timer: self.list_timer(),
        })
    }

    /// The records that `request` scans, positioned on the first, as the
    /// store holds them now: the writes committed after it don't change what
    /// it returns.
    /// A split child that holds records it doesn't keep skips them, as of the
    /// filter when the scan starts.
    pub async fn range_scan(
        &self,
        request: &RangeScanRequestView<'_>,
    ) -> Result<RangeScanIter<F>, DbError> {
        self.range_scan_counter.inc();
        add_one(&self.read_ops_total);
        let opts = IteratorOpts {
            include_internal_keys: request.include_internal_keys,
            include_upper_bound: request.end_inclusive,
        };
        let filter = self.deferred_split_filter();
        let it = self
            .kv
            .range_scan(request.start_inclusive, request.end_exclusive, opts)
            .await?;
        Ok(RangeScanIter {
            it: KeptRecordsIter::try_new(it, filter).await?,
            // Unset is true: the clients that don't know the field want them
            include_values: request.include_values.unwrap_or(true),
            timer: self.list_timer(),
        })
    }

    /// The keys that start with `prefix` and sort before `end`, or all of
    /// them if `end` is empty, internal keys included, as the store holds them
    /// now, with the record of any key at the same point in time. The iterator
    /// is positioned with `seek_ge` or `seek_lt`.
    pub fn key_prefix_iterator(&self, prefix: &[u8], end: &[u8]) -> Result<PrefixIter<F>, DbError> {
        Ok(PrefixIter {
            it: self.kv.key_prefix_iterator(prefix, end)?,
            read_ops_total: Rc::clone(&self.read_ops_total),
            encoder: self.kv.encoder(),
            kept: None,
            get_counter: Rc::clone(&self.get_counter),
        })
    }

    /// The iterator of [`key_prefix_iterator`](Self::key_prefix_iterator), for
    /// the list of an index, as Go's `ListPrefix`: it counts as a read and as
    /// a list, whose latency it records once dropped.
    pub fn list_prefix(&self, prefix: &[u8], end: &[u8]) -> Result<ListPrefixIter<F>, DbError> {
        self.list_counter.inc();
        add_one(&self.read_ops_total);
        Ok(ListPrefixIter {
            it: self.key_prefix_iterator(prefix, end)?,
            timer: self.list_timer(),
        })
    }

    /// Takes a snapshot of the database's files, which a leader sends to a
    /// follower, as Go's `Snapshot`: see [`Kv::snapshot`].
    ///
    /// # Errors
    ///
    /// Those of [`Kv::snapshot`].
    ///
    /// [`Kv::snapshot`]: crate::db::kvstore::Kv::snapshot
    pub async fn snapshot(&self) -> Result<Snapshot<F>, DbError> {
        self.kv.snapshot().await
    }

    /// The offset of the last log entry that the database applied, or
    /// [`INVALID_OFFSET`] if it applied none.
    pub async fn read_commit_offset(&self) -> Result<i64, DbError> {
        let offset = read_number(&*self.kv, COMMIT_OFFSET_KEY, &mut GetBuf::new()).await?;
        Ok(offset.unwrap_or(INVALID_OFFSET))
    }

    /// A waiter of the last key of `sequence`, as Go's `GetSequenceUpdates`:
    /// it gets the last key that the database holds, if any, then the key of
    /// every write that commits one.
    pub async fn get_sequence_updates(&self, sequence: &[u8]) -> Result<SequenceWaiter, DbError> {
        self.get_sequence_updates_counter.inc();
        // Registered before the read, as in Go: a write that commits during
        // the read gives the waiter its key, which the read's doesn't override
        let waiter = self.sequence_waiters.register(sequence);
        let mut key = Vec::new();
        if sequences::read_last_key(&self.kv, sequence, &mut key).await? {
            waiter.offer_read(&key);
        }
        Ok(waiter)
    }

    /// A reader of the notification batches from offset `start` on, which
    /// waits for them apart from the database, and reads them with
    /// [`Db::read_next_notifications`]. A negative offset reads from the first
    /// batch retained, like 0. The first reader makes the writes cache their
    /// batches for the readers, as Go's first read does.
    pub fn notifications_reader(&self, start: i64) -> NotificationsReader {
        self.notifications_tracker.reader(start)
    }

    /// Reads into `batches` the next batches of `reader`, at most 100, and
    /// moves it past them, once it waited for the first one, as Go's
    /// `ReadNextNotifications` reads once it waited.
    ///
    /// Returns `false`, without any batch, when the database retains none from
    /// there on, e.g. as the retention deleted them, after moving the reader
    /// past the last batch committed: the reader waits for the next one,
    /// rather than reading again at once, busy-spinning.
    ///
    /// Fails with [`DbError::NotificationsTrimmed`] if the retention deleted
    /// batches from there on that the read would skip.
    pub async fn read_next_notifications(
        &self,
        reader: &mut NotificationsReader,
        batches: &mut NotificationBatches,
    ) -> Result<bool, DbError> {
        let read = self
            .notifications_tracker
            .read_next(&self.kv, reader, batches)
            .await?;
        let inherited = self.inherited_notifications.borrow().clone();
        split_notifications::filter(&inherited, batches)?;
        Ok(read)
    }

    /// The offset of the last notification batch that the retention deleted,
    /// or -1.
    pub fn trimmed_notifications_offset(&self) -> i64 {
        self.notifications_tracker.trimmed_offset()
    }

    fn list_timer(&self) -> ListTimer {
        let runtime = self.kv.runtime().clone();
        let start = runtime.now();
        (Rc::clone(&self.list_latency_histo), runtime, start)
    }
}

/// The latency of a list or of a scan, from its start: the histogram, the clock
/// and the start, which its iterator records once its caller drops it, as Go's
/// iterators record theirs once closed.
pub(super) type ListTimer = (Rc<LatencyHistogram>, Runtime, Instant);

pub(super) fn record_list((histogram, runtime, start): &ListTimer) {
    histogram.record(runtime.now() - *start);
}
