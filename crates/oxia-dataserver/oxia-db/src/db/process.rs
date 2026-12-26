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

//! The requests of the entries, each in a batch of its own: the batch that the Go database commits
//! for it, byte for byte.

use std::rc::Rc;

use buffa::{Message, RepeatedView, SizeCache};
use oxia_checksum::Checksum;
use oxia_proto::io::oxia::proto::v1::{WriteRequestView, WriteResponse};
use oxia_proto::proto::__buffa::view::oneof::control_request;
use oxia_proto::proto::ControlRequestView;
use oxia_proto::replication::Feature;
use roble::Fs;

use super::apply::{Rejection, Written};
use super::inner::{
    CHECKSUM_KEY, COMMIT_OFFSET_KEY, Inner, LAST_VERSION_ID_KEY, LOG_TARGET, Scratch,
};
use super::operations::Operations;
use super::records::{feature_flag_key, put_number};
use crate::kvstore::WriteBatch;
use crate::notifications::NOTIFICATIONS_PREFIX;
use crate::split::deferred_filter::DeferredSplitFilter;
use crate::{DbError, feature, split};

impl<F: Fs> Inner<F> {
    /// Applies the write request of the log entry at `offset`, in a batch of its own, and writes
    /// what it did to `response`.
    ///
    /// A request that is rejected has no effect: its batch only records the offset, as applied.
    /// On an error, nothing is committed. Either way, the response says nothing.
    ///
    /// The writes that a split child leads itself have a `split_filter` while it still holds
    /// records of the other child: for them, those don't exist. The first one ends the
    /// notifications that it inherited.
    pub(super) async fn process_write(
        &self,
        request: WriteRequestView<'_>,
        offset: i64,
        timestamp: u64,
        split_filter: Option<&DeferredSplitFilter>,
        scratch: &mut Scratch,
        response: &mut WriteResponse,
    ) -> Result<Written, DbError> {
        if split_filter.is_some() {
            self.close_inherited_notifications(offset, timestamp)
                .await?;
        }
        self.metrics.puts.add(request.puts.len() as u64);
        self.metrics.deletes.add(request.deletes.len() as u64);
        self.metrics
            .delete_ranges
            .add(request.delete_ranges.len() as u64);
        let _timer = self.metrics.batch_write_latency.timer();
        let written = self
            .apply_write(request, offset, timestamp, split_filter, scratch, response)
            .await;
        if !matches!(written, Ok(Written::Done)) {
            // What the operations before the failure did isn't committed: Go
            // returns no response
            response.clear();
        }
        written
    }

    /// Applies the write of [`Inner::process_write`]. Unless it is done, `response` still says what
    /// the operations before the failure did.
    async fn apply_write(
        &self,
        request: WriteRequestView<'_>,
        offset: i64,
        timestamp: u64,
        split_filter: Option<&DeferredSplitFilter>,
        scratch: &mut Scratch,
        response: &mut WriteResponse,
    ) -> Result<Written, DbError> {
        let mut batch = self.kv.write_batch();
        scratch.notifications.start(
            self.notifications_tracker.enabled(),
            self.shard,
            offset,
            timestamp,
        );
        scratch
            .notifications
            .set_split_filter(split_filter.cloned());
        scratch.generated_keys.clear();
        let mut operations = Operations {
            batch: &mut batch,
            scratch,
            features: self.features.get(),
            version_id: self.committed_version_id.get(),
            timestamp,
            records_deleted: false,
            split_filter,
        };
        let ops = request.puts.len() + request.deletes.len() + request.delete_ranges.len();
        let applied = operations.apply(request, response).await;
        if operations.records_deleted {
            // Whether the write commits or not
            self.notifications_tracker.records_deleted();
        }
        let version_id = operations.version_id;
        let rejection = match applied {
            // A notification batch is not an entry: the write that reads one as a record is
            // rejected, rather than the record found damaged
            Err(DbError::CorruptedRecord { key, .. }) if key.starts_with(NOTIFICATIONS_PREFIX) => {
                Some(Rejection::InvalidSystemRecord { key })
            }
            applied => applied?,
        };
        if let Some(rejection) = rejection {
            drop(batch);
            self.record_applied(offset, timestamp, &mut scratch.sizes)
                .await?;
            tracing::warn!(
                target: LOG_TARGET,
                namespace = self.namespace,
                shard = self.shard,
                offset,
                error = %rejection,
                "Rejected write request, it has no effect"
            );
            return Ok(Written::Rejected(rejection));
        }
        self.write_ops_total
            .set(self.write_ops_total.get() + ops as u64);

        let sizes = &mut scratch.sizes;
        put_number(&mut batch, sizes, COMMIT_OFFSET_KEY, offset, timestamp)?;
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
        for (sequence, key) in scratch.generated_keys.iter() {
            self.sequence_waiters.updated(sequence, key);
        }
        Ok(Written::Done)
    }

    /// Records the entry at `offset` as applied, with no effect, as for a write that is
    /// rejected: the leader answers the client with the reason and moves on. Failing the entry
    /// instead would leave the followers retrying it forever, and no other member could become
    /// leader.
    ///
    /// Only the commit offset is written, and the checksum is left as it is: the records, the
    /// notifications and the checksum are those of a member that dropped the request without
    /// recording it, like the leaders of the versions before.
    pub(super) async fn record_applied(
        &self,
        offset: i64,
        timestamp: u64,
        sizes: &mut SizeCache,
    ) -> Result<(), DbError> {
        let mut batch = self.kv.write_batch();
        put_number(&mut batch, sizes, COMMIT_OFFSET_KEY, offset, timestamp)?;
        batch.commit().await
    }

    /// Applies the control request of the log entry at `offset`, in a
    /// batch of its own, and returns the checksum of the database as it was
    /// before, which the request records.
    ///
    /// A step of the deferred filter of a split child drops the records that
    /// the child doesn't keep, with their internal keys, and the last step ends the filter.
    ///
    /// Fails on a request to enable a feature that this binary doesn't
    /// support: applying the entries after it with the feature off would
    /// silently diverge from the replicas that support it.
    pub(super) async fn process_control_request(
        &self,
        request: ControlRequestView<'_>,
        offset: i64,
        timestamp: u64,
        scratch: &mut Scratch,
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

        let mut batch = self.kv.write_batch();
        let sizes = &mut scratch.sizes;
        put_number(&mut batch, sizes, COMMIT_OFFSET_KEY, offset, timestamp)?;
        // In the order of the request, as Go writes them
        for feature in features.iter() {
            let number = feature.to_i32();
            feature_flag_key(number, &mut scratch.key);
            let value = i64::from(number);
            put_number(&mut batch, sizes, &scratch.key, value, timestamp)?;
        }
        let mut split_filter = None;
        let mut inherited = None;
        if let Some(step) = &step {
            split_filter = self
                .apply_split_filter(&mut batch, step, timestamp, scratch)
                .await?;
            if split_filter.is_none() {
                inherited =
                    self.close_inherited_notifications_with_filter(&mut batch, offset, timestamp)?;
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

    /// Ends the notifications that a split child inherited before the entry at `offset`, if they
    /// haven't ended: the child delivers all those from there on.
    async fn close_inherited_notifications(
        &self,
        offset: i64,
        timestamp: u64,
    ) -> Result<(), DbError> {
        if !split::notifications::is_open(&self.inherited_notifications.borrow()) {
            return Ok(());
        }
        let closed =
            split::notifications::closed_at(&self.inherited_notifications.borrow(), offset - 1);
        let mut batch = self.kv.write_batch();
        split::notifications::put_inherited_notifications(&mut batch, &closed, timestamp)?;
        batch.commit().await?;
        self.inherited_notifications.replace(closed);
        Ok(())
    }

    fn close_inherited_notifications_with_filter(
        &self,
        batch: &mut WriteBatch<'_, F>,
        offset: i64,
        timestamp: u64,
    ) -> Result<Option<split::notifications::InheritedNotifications>, DbError> {
        let inherited = self.inherited_notifications.borrow();
        if !split::notifications::is_open(&inherited) {
            return Ok(None);
        }
        let closed = split::notifications::closed_at(&inherited, offset - 1);
        split::notifications::put_inherited_notifications(batch, &closed, timestamp)?;
        Ok(Some(closed))
    }
}
