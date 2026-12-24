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

//! The writes, proposed and synced one at a time.

use std::rc::Rc;

use buffa::Message;
use oxia_proto::io::oxia::proto::v1::{WriteRequest, WriteResponse};
use oxia_proto::proto::{ControlRequest, LogEntryValue, RecordChecksumRequest};
use oxia_proto::replication::LogEntry;
use roble::Fs;
use tokio::sync::oneshot;

use super::apply::{Answer, Proposal, Proposals};
use super::leader_controller::LeaderController;
use super::log::write_entry_value;
use crate::controller::lead::quorum_ack_tracker::QuorumAckTracker;
use crate::controller::lead::session_manager::Sessions;
use crate::controller::term::Role;
use crate::error::LeaderError;
use crate::rpc::rpc_provider::ReplicationRpc;
use oxia_wal::Wal;

impl<F: Fs + 'static, R: ReplicationRpc + 'static> LeaderController<F, R> {
    /// Writes `request`, as Go's `Write`: it appends it to the log, and
    /// answers once it is applied to the database.
    ///
    /// # Errors
    ///
    /// - [`LeaderError::NotLeader`]: the shard doesn't lead.
    /// - [`LeaderError::EntryTooLarge`]: the write doesn't fit in a segment of
    ///   the log.
    /// - [`LeaderError::Db`] with [`DbError::WriteRejected`]: the write was
    ///   rejected, and applied with no effect.
    /// - [`LeaderError::NotApplied`]: the term ended before it was applied,
    ///   as it or an entry before it kept failing to apply: the next leader
    ///   applies it.
    /// - Those of the log.
    ///
    /// [`DbError::WriteRejected`]: oxia_db::DbError::WriteRejected
    pub async fn write(&self, request: WriteRequest) -> Result<WriteResponse, LeaderError> {
        self.propose_write(request).await?.await
    }

    /// Appends `request` to the log, as [`write`](Self::write) does, and
    /// returns what waits for it to be applied: the writes proposed one after
    /// the other are applied, and answered, in that order, as Go's write
    /// stream answers them.
    ///
    /// # Errors
    ///
    /// Those of [`write`](Self::write), when it appends, and then when it
    /// waits.
    pub async fn propose_write(
        &self,
        request: WriteRequest,
    ) -> Result<impl Future<Output = Result<WriteResponse, LeaderError>> + '_, LeaderError> {
        let value = write_entry_value(request);
        let (answer, answered) = oneshot::channel();
        let offset = {
            let _role = self.role.read().await;
            self.propose(|_| value, Some(answer)).await?
        };
        Ok(async move {
            self.sync_to(offset).await?;
            answered
                .await
                .unwrap_or(Err(LeaderError::NotApplied { offset }))
        })
    }

    /// Writes the request that `request` gives for the offset of its entry,
    /// for `sessions`, and waits for it to be applied, as Go's `writeBlock`.
    /// It fails with [`LeaderError::NotLeader`] once `sessions` is stopped,
    /// which a new term or the close of the shard does with the gate held:
    /// no write of a stopped manager is appended.
    pub(in crate::controller::lead) async fn write_block(
        &self,
        sessions: &Sessions,
        request: impl FnOnce(i64) -> WriteRequest,
    ) -> Result<WriteResponse, LeaderError> {
        let (answer, answered) = oneshot::channel();
        let offset = {
            let _role = self.role.read().await;
            if sessions.is_stopped() {
                return Err(LeaderError::NotLeader);
            }
            let shard = self.shard;
            let value = |offset| {
                write_entry_value(WriteRequest {
                    shard: Some(shard),
                    ..request(offset)
                })
            };
            self.propose(value, Some(answer)).await?
        };
        self.sync_to(offset).await?;
        answered
            .await
            .unwrap_or(Err(LeaderError::NotApplied { offset }))
    }

    /// Proposes a `RecordChecksumRequest`, as Go's `ProposeRecordChecksum`:
    /// each replica that applies it has the checksum of its database at the
    /// same offset. It logs whether the entry was applied, and fails no
    /// caller.
    pub async fn propose_record_checksum(&self) {
        let term = self.term();
        match self.record_checksum().await {
            Ok(()) => tracing::debug!(
                namespace = self.namespace,
                shard = self.shard,
                term,
                "Recorded checksum"
            ),
            Err(error) => tracing::warn!(
                namespace = self.namespace,
                shard = self.shard,
                term,
                %error,
                "Failed to record checksum"
            ),
        }
    }

    async fn record_checksum(&self) -> Result<(), LeaderError> {
        let value = LogEntryValue {
            value: ControlRequest {
                value: RecordChecksumRequest::default().into(),
                ..ControlRequest::default()
            }
            .into(),
            ..LogEntryValue::default()
        };
        let (answer, answered) = oneshot::channel();
        let offset = {
            let _role = self.role.read().await;
            self.propose(|_| value.encode_to_vec(), Some(answer))
                .await?
        };
        self.sync_to(offset).await?;
        answered
            .await
            .unwrap_or(Err(LeaderError::NotApplied { offset }))
            .map(drop)
    }

    /// Appends the entry of the value that `value` gives for its offset to
    /// the log, and queues it to be applied, as Go's `proposeLocked`. The
    /// caller holds the gate.
    pub(super) async fn propose(
        &self,
        value: impl FnOnce(i64) -> Vec<u8>,
        answer: Option<Answer>,
    ) -> Result<i64, LeaderError> {
        let _turn = self.proposing.lock().await;
        let proposed_at = self.runtime.now();
        let (entry, tracker, proposals) = {
            let state = self.state.borrow();
            let leading = state
                .leading
                .as_ref()
                .filter(|_| state.role == Role::Leader)
                .ok_or(LeaderError::NotLeader)?;
            if state.frozen {
                // The clients route their writes again, to the split children
                // once the split completes
                return Err(LeaderError::NotLeader);
            }
            let offset = leading.tracker.peek_next_offset();
            let entry = LogEntry {
                term: state.term,
                offset,
                value: value(offset),
                timestamp: self.now_millis(),
                ..LogEntry::default()
            };
            (
                entry,
                Rc::clone(&leading.tracker),
                Rc::clone(&leading.proposals),
            )
        };
        tracing::debug!(
            namespace = self.namespace,
            shard = self.shard,
            term = entry.term,
            offset = entry.offset,
            timestamp = entry.timestamp,
            "Appending proposal to WAL"
        );
        let (size, max) = (entry.encoded_len() as usize, self.wal.max_entry_size());
        if size > max {
            return Err(LeaderError::EntryTooLarge { size, max });
        }
        let record_latency = || {
            let latency = self.runtime.now() - proposed_at;
            self.metrics.write_latency.record(latency);
        };
        let crc = self
            .wal
            .append_async(&entry, None)
            .await
            .inspect_err(|_| record_latency())?;
        // Only once appended: an entry that fails to append takes no offset
        let offset = tracker.next_offset();
        proposals.push(Proposal {
            entry,
            crc,
            proposed_at,
            answer,
        });
        Ok(offset)
    }

    /// Syncs the log, and advances the head offset to the entries synced.
    pub(super) async fn sync(&self) -> Result<(), LeaderError> {
        self.wal.sync().await?;
        self.advance_head_offset();
        Ok(())
    }

    /// Syncs the log up to the entry `offset`, and advances the head offset to
    /// the entries synced.
    pub(super) async fn sync_to(&self, offset: i64) -> Result<(), LeaderError> {
        self.wal.sync_to(offset).await?;
        self.advance_head_offset();
        Ok(())
    }

    fn advance_head_offset(&self) {
        if let Some(leading) = &self.state.borrow().leading {
            leading.tracker.advance_head_offset(self.wal.last_offset());
        }
    }
}

/// Syncs the entries of the term once they are proposed, until `proposals` is
/// closed, as the sync goroutine of Go's log: a write is synced whether its
/// caller waits for it or not, as the caller of a stream waits for its writes
/// one after the other, or may have left.
///
/// A sync that fails is left to the callers, which sync their entries again,
/// and get its error. If they left, the next proposal syncs the entries, as in
/// Go.
pub(super) async fn sync_proposals<F: Fs>(
    wal: Rc<Wal<F>>,
    tracker: Rc<QuorumAckTracker>,
    proposals: Rc<Proposals>,
) {
    while proposals.appended().await {
        if wal.sync().await.is_ok() {
            tracker.advance_head_offset(wal.last_offset());
        }
    }
}
