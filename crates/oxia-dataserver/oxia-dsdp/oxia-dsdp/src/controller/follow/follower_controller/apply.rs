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

use std::rc::{Rc, Weak};
use std::time::Duration;

use buffa::MessageView;
use oxia_proto::io::oxia::proto::v1::WriteResponse;
use oxia_proto::replication::{LogEntry, LogEntryView};
use roble::Fs;

use super::follower_controller::FollowerController;
use crate::controller::follow::log_synchronizer::unless_canceled;
use crate::controller::lead::WrapperUpdateCallback;
use crate::controller::statemachine::{apply_log_entry, apply_log_entry_with_split_filter};
use crate::error::FollowerError;
use crate::error::{StateMachineError, WalError};

/// How long the state applier first waits to retry an entry that fails, as
/// Go's `DefaultInitialInterval`; it waits half as long again after each
/// failure, up to [`MAX_RETRY_INTERVAL`], with a jitter of half of it.
const INITIAL_RETRY_INTERVAL: Duration = Duration::from_millis(100);
const MAX_RETRY_INTERVAL: Duration = Duration::from_secs(60);

impl<F: Fs + 'static> FollowerController<F> {
    async fn apply_committed_entries(
        &self,
        max_inclusive: i64,
        callback: &mut WrapperUpdateCallback,
    ) -> Result<(), FollowerError> {
        tracing::debug!(
            namespace = self.namespace,
            shard = self.shard,
            min_exclusive = self.commit_offset.get(),
            max_inclusive,
            head_offset = self.wal.last_offset(),
            "Apply committed entries"
        );
        if max_inclusive <= self.commit_offset.get() {
            return Ok(());
        }
        let (snapshot_generation, max_inclusive) = {
            let _lock = self.rw_mutex.read().await;
            (
                self.snapshot_generation.get(),
                max_inclusive.min(self.wal.last_offset()),
            )
        };
        let mut progressed = true;
        while progressed && self.commit_offset.get() < max_inclusive {
            let first_appended = self
                .apply_appended_entries(snapshot_generation, max_inclusive, callback)
                .await?;
            let commit_offset = self.commit_offset.get();
            let wal_max_inclusive = max_inclusive.min(first_appended - 1);
            if wal_max_inclusive <= commit_offset {
                return Ok(());
            }
            self.apply_wal_entries(snapshot_generation, wal_max_inclusive, callback)
                .await?;
            progressed = self.commit_offset.get() != commit_offset;
        }
        Ok(())
    }

    async fn apply_appended_entries(
        &self,
        snapshot_generation: u64,
        max_inclusive: i64,
        callback: &mut WrapperUpdateCallback,
    ) -> Result<i64, FollowerError> {
        loop {
            let _lock = self.rw_mutex.read().await;
            let synchronizer = self
                .log_synchronizer
                .borrow()
                .clone()
                .filter(|synchronizer| {
                    synchronizer.is_valid() && self.snapshot_generation.get() == snapshot_generation
                });
            let Some(synchronizer) = synchronizer else {
                return Ok(i64::MAX);
            };
            let offset = self.commit_offset.get() + 1;
            if offset > max_inclusive {
                return Ok(i64::MAX);
            }
            let (next, first_offset) = synchronizer.appended.borrow_mut().take(offset);
            let Some(next) = next else {
                return Ok(first_offset);
            };
            self.apply_entry(&next.entry, next.entry_crc, callback)
                .await?;
        }
    }

    pub(super) async fn apply_wal_entries(
        &self,
        snapshot_generation: u64,
        max_inclusive: i64,
        callback: &mut WrapperUpdateCallback,
    ) -> Result<(), FollowerError> {
        let (mut reader, mut offset, max_inclusive) = {
            let _lock = self.rw_mutex.read().await;
            let Some(wal) = self.wal.get() else {
                return Ok(());
            };
            // A cursor waits at the head: it reads the durable entries only
            let max_inclusive = max_inclusive.min(wal.last_offset());
            let commit_offset = self.commit_offset.get();
            let first = u64::try_from(commit_offset + 1).unwrap_or(0);
            let reader = wal.log().cursor(first).map_err(|error| {
                tracing::error!(
                    namespace = self.namespace,
                    shard = self.shard,
                    %error,
                    "Error opening reader used for applying committed entries"
                );
                WalError::from(error)
            })?;
            (reader, commit_offset + 1, max_inclusive)
        };
        while offset <= max_inclusive {
            let read = match reader.next().await {
                Ok(Some(read)) => read,
                Ok(None) => return Ok(()),
                Err(error) => {
                    tracing::error!(
                        namespace = self.namespace,
                        shard = self.shard,
                        %error,
                        "Error reading committed entry"
                    );
                    return Err(WalError::from(error).into());
                }
            };
            let entry =
                LogEntryView::decode_view(&read).map_err(StateMachineError::InvalidEntry)?;
            tracing::debug!(
                namespace = self.namespace,
                shard = self.shard,
                offset = entry.offset,
                "Reading entry"
            );
            if entry.offset != offset {
                // An append failed, and the stream drops the entries after it
                return Err(WalError::Misplaced {
                    expected: entry.offset,
                    actual: offset,
                }
                .into());
            }
            let _lock = self.rw_mutex.read().await;
            if self.snapshot_generation.get() != snapshot_generation {
                tracing::info!(
                    namespace = self.namespace,
                    shard = self.shard,
                    offset = entry.offset,
                    "Discarded the committed entries read before the snapshot install"
                );
                return Ok(());
            }
            let crc = read.meta().checksum.unwrap_or_default();
            self.apply_entry_view(&entry, crc, callback).await?;
            offset += 1;
        }
        Ok(())
    }

    async fn apply_entry(
        &self,
        entry: &LogEntry,
        entry_crc: u32,
        callback: &mut WrapperUpdateCallback,
    ) -> Result<(), FollowerError> {
        let view = LogEntryView {
            term: entry.term,
            offset: entry.offset,
            value: &entry.value,
            timestamp: entry.timestamp,
            ..LogEntryView::default()
        };
        self.apply_entry_view(&view, entry_crc, callback).await
    }

    /// Applies the committed entry that follows the commit offset, whose
    /// record in the log has the CRC `entry_crc`. The caller holds the read
    /// lock: a snapshot installed after it sets its own commit offset, which
    /// must not be moved back.
    async fn apply_entry_view(
        &self,
        entry: &LogEntryView<'_>,
        entry_crc: u32,
        callback: &mut WrapperUpdateCallback,
    ) -> Result<(), FollowerError> {
        let db = self.db()?;
        let response = &mut WriteResponse::default();
        let split_hash_range = self
            .split_hash_range
            .borrow()
            .clone()
            .filter(|_| db.deferred_split_filter().is_none());
        let checksum = match split_hash_range {
            Some(hash_range) => {
                apply_log_entry_with_split_filter(&db, entry, callback, &hash_range, response)
                    .await?
            }
            None => apply_log_entry(&db, entry, callback, response).await?,
        };
        self.commit_offset.set(entry.offset);
        if let Some(wal) = self.wal.get() {
            wal.set_applied(entry.offset);
        }
        if let Some(checksum) = checksum {
            self.metrics.checksum.record(i64::from(checksum.0));
            self.metrics.wal_checksum.record(i64::from(entry_crc));
        }
        Ok(())
    }
}

pub(super) async fn state_applier<F: Fs + 'static>(fc: Weak<FollowerController<F>>) {
    let mut callback = WrapperUpdateCallback::default();
    let mut interval = INITIAL_RETRY_INTERVAL;
    while let Some(controller) = fc.upgrade() {
        let cancel = controller.cancel.clone();
        let cond = Rc::clone(&controller.state_applier_cond);
        let runtime = controller.runtime.clone();
        let max_inclusive = controller.advertised_commit_offset.get();
        let applied = controller
            .apply_committed_entries(max_inclusive, &mut callback)
            .await;
        let waited = match applied {
            Ok(()) => {
                interval = INITIAL_RETRY_INTERVAL;
                drop(controller);
                unless_canceled(&cancel, cond.notified()).await
            }
            Err(error) => {
                let jitter = runtime.random_below(1001) as f64 / 1000.0;
                let delay = interval.mul_f64(0.5 + jitter);
                interval = interval.mul_f64(1.5).min(MAX_RETRY_INTERVAL);
                tracing::error!(
                    namespace = controller.namespace,
                    shard = controller.shard,
                    term = controller.term.get(),
                    %error,
                    retry_after = ?delay,
                    "State applier failed, retrying"
                );
                drop(controller);
                unless_canceled(&cancel, runtime.sleep(delay)).await
            }
        };
        if waited.is_none() {
            return;
        }
    }
}
