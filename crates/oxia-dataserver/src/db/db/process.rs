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

use buffa::{Message, RepeatedView, SizeCache};
use oxia_common::crc::Checksum;
use oxia_common::feature::{self};
use oxia_proto::io::oxia::proto::v1::{WriteRequestView, WriteResponse};
use oxia_proto::proto::__buffa::view::oneof::control_request;
use oxia_proto::proto::ControlRequestView;
use oxia_proto::replication::Feature;
use roble::Fs;

use super::callback::UpdateCallback;
use super::db::{CHECKSUM_KEY, COMMIT_OFFSET_KEY, Db, LAST_VERSION_ID_KEY, Scratch};
use super::error::{DbError, Rejection};
use super::records::{feature_flag_key, put_number};
use super::write::Write;
use crate::db::kvstore::WriteBatch;
use crate::db::{DeferredSplitFilter, split_notifications};

impl<F: Fs> Db<F> {
    /// Applies the write request of the log entry at `commit_offset`, in a
    /// batch of its own, and writes what it did to `response`.
    ///
    /// A request that is rejected has no effect: its batch only records the
    /// offset, as applied, and it returns [`DbError::WriteRejected`]. On any
    /// other error, nothing is committed. Either way, the response says
    /// nothing.
    pub async fn process_write(
        &self,
        request: WriteRequestView<'_>,
        commit_offset: i64,
        timestamp: u64,
        callback: &mut impl UpdateCallback,
        response: &mut WriteResponse,
    ) -> Result<(), DbError> {
        let split_filter = self.deferred_split_filter();
        if split_filter.is_some() {
            self.close_inherited_notifications(commit_offset, timestamp)
                .await?;
        }
        self.write_with_filter(
            request,
            commit_offset,
            timestamp,
            callback,
            response,
            split_filter.as_deref(),
        )
        .await
    }

    pub(in crate::db) async fn write_with_filter(
        &self,
        request: WriteRequestView<'_>,
        commit_offset: i64,
        timestamp: u64,
        callback: &mut impl UpdateCallback,
        response: &mut WriteResponse,
        split_filter: Option<&DeferredSplitFilter>,
    ) -> Result<(), DbError> {
        self.put_counter.add(request.puts.len() as u64);
        self.delete_counter.add(request.deletes.len() as u64);
        self.delete_ranges_counter
            .add(request.delete_ranges.len() as u64);
        let _timer = self.batch_write_latency_histo.timer();
        let result = self
            .apply_write(
                request,
                commit_offset,
                timestamp,
                callback,
                response,
                split_filter,
            )
            .await;
        if result.is_err() {
            // What the operations before the failure did isn't committed: Go
            // returns no response
            response.clear();
        }
        result
    }

    /// Applies the write of [`Db::process_write`]. On an error, `response`
    /// still says what the operations before it did.
    async fn apply_write(
        &self,
        request: WriteRequestView<'_>,
        commit_offset: i64,
        timestamp: u64,
        callback: &mut impl UpdateCallback,
        response: &mut WriteResponse,
        split_filter: Option<&DeferredSplitFilter>,
    ) -> Result<(), DbError> {
        let mut scratch = self.scratch.lock().await;
        let scratch = &mut *scratch;
        let mut batch = self.kv.write_batch();
        scratch.notifications.start(
            self.notifications_tracker.enabled(),
            self.shard,
            commit_offset,
            timestamp,
        );
        scratch
            .notifications
            .set_split_filter(split_filter.cloned());
        scratch.sequence_updates.clear();
        let mut write = Write {
            batch: &mut batch,
            scratch,
            features: self.features.get(),
            version_id: self.committed_version_id.get(),
            timestamp,
            callback,
            records_deleted: false,
            split_filter,
        };
        let ops = request.puts.len() + request.deletes.len() + request.delete_ranges.len();
        let applied = write.apply(request, response).await;
        if write.records_deleted {
            // Whether the write commits or not
            self.notifications_tracker.records_deleted();
        }
        match applied {
            Err(DbError::WriteRejected(rejection)) => {
                drop(batch);
                return self
                    .reject_write(rejection, commit_offset, timestamp, &mut scratch.sizes)
                    .await;
            }
            result => result?,
        }
        self.write_ops_total
            .set(self.write_ops_total.get() + ops as u64);
        let version_id = write.version_id;

        let sizes = &mut scratch.sizes;
        put_number(
            &mut batch,
            sizes,
            COMMIT_OFFSET_KEY,
            commit_offset,
            timestamp,
        )?;
        put_number(
            &mut batch,
            sizes,
            LAST_VERSION_ID_KEY,
            version_id,
            timestamp,
        )?;
        scratch.notifications.write(&mut batch)?;
        let mut checksum = self.committed_checksum.get();
        if !checksum.is_zero() || self.features.get().contains(Feature::FEATURE_DB_CHECKSUM) {
            checksum = batch.checksum(checksum);
            // The CRC as it is, not the masked value of a stored CRC, as Go
            // records it
            let crc = i64::from(checksum.0);
            put_number(&mut batch, &mut scratch.sizes, CHECKSUM_KEY, crc, timestamp)?;
        }
        batch.commit().await?;
        self.committed_version_id.set(version_id);
        self.committed_checksum.set(checksum);
        self.notifications_tracker.committed(&scratch.notifications);
        // Only once committed, as in Go: a waiter must never get a key that
        // no record has, e.g. of a write that failed after its sequential put
        for (sequence, key) in scratch.sequence_updates.iter() {
            self.sequence_waiters.updated(sequence, key);
        }
        Ok(())
    }

    /// Records the write request at `commit_offset` as applied, with no
    /// effect, and returns why it was rejected. The leader answers the client
    /// with the error and moves on: failing the log entry instead would leave
    /// the followers retrying it forever, and no other replica could become
    /// leader.
    ///
    /// Only the commit offset is written, and the checksum is left as it is:
    /// the records, the notifications and the checksum are those of a replica
    /// that dropped the request without recording it, like the leaders of the
    /// versions before.
    async fn reject_write(
        &self,
        rejection: Rejection,
        commit_offset: i64,
        timestamp: u64,
        sizes: &mut SizeCache,
    ) -> Result<(), DbError> {
        let mut batch = self.kv.write_batch();
        put_number(
            &mut batch,
            sizes,
            COMMIT_OFFSET_KEY,
            commit_offset,
            timestamp,
        )?;
        batch.commit().await?;
        Err(DbError::WriteRejected(rejection))
    }

    /// Applies the control request of the log entry at `commit_offset`, in a
    /// batch of its own, and returns the checksum of the database as it was
    /// before, which the request records.
    ///
    /// A step of the deferred filter of a split child drops the records that
    /// the child doesn't keep, with what `callback` deletes with them, and
    /// the last step ends the filter.
    ///
    /// Fails on a request to enable a feature that this binary doesn't
    /// support: applying the entries after it with the feature off would
    /// silently diverge from the replicas that support it.
    pub async fn process_control_request(
        &self,
        request: ControlRequestView<'_>,
        commit_offset: i64,
        timestamp: u64,
        callback: &mut impl UpdateCallback,
    ) -> Result<Checksum, DbError> {
        let mut step = None;
        let features = match request.value {
            Some(control_request::Value::FeatureEnable(enable)) => enable.features,
            // The checksum that it records is the one returned
            Some(control_request::Value::RecordChecksum(_)) => RepeatedView::default(),
            Some(control_request::Value::SplitFilter(split_filter)) => {
                step = Some(split_filter);
                RepeatedView::default()
            }
            None => return Err(DbError::UnsupportedControlRequest),
        };
        let unsupported = feature::unsupported(features.iter().copied());
        if !unsupported.is_empty() {
            return Err(DbError::UnsupportedFeatures(unsupported));
        }

        let mut scratch = self.scratch.lock().await;
        let Scratch {
            key,
            sizes,
            dropped,
            ..
        } = &mut *scratch;
        let mut batch = self.kv.write_batch();
        put_number(
            &mut batch,
            sizes,
            COMMIT_OFFSET_KEY,
            commit_offset,
            timestamp,
        )?;
        // In the order of the request, as Go writes them
        for feature in features.iter() {
            let number = feature.to_i32();
            feature_flag_key(number, key);
            put_number(&mut batch, sizes, key, i64::from(number), timestamp)?;
        }
        let mut split_filter = None;
        let mut inherited = None;
        if let Some(step) = &step {
            split_filter = self
                .apply_split_filter(&mut batch, step, callback, dropped, timestamp)
                .await?;
            if split_filter.is_none() {
                inherited = self.close_inherited_notifications_with_filter(
                    &mut batch,
                    commit_offset,
                    timestamp,
                )?;
            }
        }
        batch.commit().await?;
        for feature in features
            .iter()
            .filter_map(|feature| feature::supported(*feature))
        {
            self.enable_feature(feature);
        }
        if step.is_some() {
            self.deferred_split_filter
                .replace(split_filter.map(Rc::new));
        }
        if let Some(inherited) = inherited {
            self.inherited_notifications.replace(inherited);
        }
        Ok(self.committed_checksum.get())
    }

    async fn close_inherited_notifications(
        &self,
        offset: i64,
        timestamp: u64,
    ) -> Result<(), DbError> {
        if !split_notifications::is_open(&self.inherited_notifications.borrow()) {
            return Ok(());
        }
        let closed =
            split_notifications::closed_at(&self.inherited_notifications.borrow(), offset - 1);
        let mut batch = self.kv.write_batch();
        split_notifications::put_inherited_notifications(&mut batch, &closed, timestamp)?;
        batch.commit().await?;
        self.inherited_notifications.replace(closed);
        Ok(())
    }

    fn close_inherited_notifications_with_filter(
        &self,
        batch: &mut WriteBatch<'_, F>,
        offset: i64,
        timestamp: u64,
    ) -> Result<Option<split_notifications::InheritedNotifications>, DbError> {
        let inherited = self.inherited_notifications.borrow();
        if !split_notifications::is_open(&inherited) {
            return Ok(None);
        }
        let closed = split_notifications::closed_at(&inherited, offset - 1);
        split_notifications::put_inherited_notifications(batch, &closed, timestamp)?;
        Ok(Some(closed))
    }
}
