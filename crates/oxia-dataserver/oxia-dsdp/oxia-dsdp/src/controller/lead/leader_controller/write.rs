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

//! The writes: proposed one at a time, and made durable in their order.

use std::pin::pin;
use std::rc::Rc;

use buffa::Message;
use oxia_proto::io::oxia::proto::v1::{WriteRequest, WriteResponse};
use oxia_proto::proto::{ControlRequest, LogEntryValue, RecordChecksumRequest};
use oxia_proto::replication::LogEntry;
use oxia_rt::Runtime;
use roble::Fs;
use tokio::sync::oneshot;

use super::apply::{Answer, Appended, Proposal, Proposals};
use super::leader_controller::{LeaderController, Metrics};
use super::log::write_entry_value;
use crate::controller::lead::quorum_ack_tracker::QuorumAckTracker;
use crate::controller::lead::session_manager::Sessions;
use crate::controller::term::Role;
use crate::error::{LeaderError, WalError};
use crate::rpc::rpc_provider::ReplicationRpc;
use crate::wal::{ShardLog, WalFailure, appended_crc};
use fanwal::Log;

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
    /// - [`LeaderError::Rewinding`]: an append before it failed, and the log
    ///   dropped it.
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
        answered
            .await
            .unwrap_or(Err(LeaderError::NotApplied { offset }))
            .map(drop)
    }

    /// Appends the entry of the value that `value` gives for its offset to
    /// the log, and queues it to be made durable, then applied, as Go's
    /// `proposeLocked`. The caller holds the gate.
    pub(super) async fn propose(
        &self,
        value: impl FnOnce(i64) -> Vec<u8>,
        answer: Option<Answer>,
    ) -> Result<i64, LeaderError> {
        self.wal_failure.check()?;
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
            if leading.proposals.is_rewinding() {
                return Err(LeaderError::Rewinding);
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
        let (size, max) = (entry.encoded_len() as usize, self.max_entry_size);
        if size > max {
            return Err(LeaderError::EntryTooLarge { size, max });
        }
        // The log gives the entry the next offset now, the one it holds
        let append = self
            .wal
            .append_entry(&entry, &mut self.encoded.borrow_mut());
        let offset = tracker.next_offset();
        proposals.append(Appended {
            append,
            proposal: Proposal {
                offset: entry.offset,
                proposed_at,
                answer,
            },
        });
        Ok(offset)
    }

    /// The number of times the log dropped entries after a failed append, in
    /// the term that the shard leads.
    pub(super) fn rewinds(&self) -> u64 {
        let state = self.state.borrow();
        let leading = state.leading.as_ref();
        leading.map_or(0, |leading| leading.proposals.rewinds())
    }

    /// Waits for the entries proposed so far to be durable, and the head
    /// offset to cover them, as Go's sync of the log.
    ///
    /// # Errors
    ///
    /// [`LeaderError::Rewinding`]: the log dropped entries after a failed
    /// append since the shard counted `rewinds`, and
    /// [`LeaderError::NotLeader`] once the term ends.
    pub(super) async fn wait_proposed(&self, rewinds: u64) -> Result<(), LeaderError> {
        let (tracker, proposals) = {
            let state = self.state.borrow();
            let Some(leading) = state.leading.as_ref() else {
                return Ok(());
            };
            (Rc::clone(&leading.tracker), Rc::clone(&leading.proposals))
        };
        loop {
            // Registered before the checks, so that no progress is missed
            let mut progress = pin!(proposals.progress().notified());
            progress.as_mut().enable();
            if proposals.rewinds() != rewinds {
                return Err(LeaderError::Rewinding);
            }
            if tracker.head_offset() >= tracker.peek_next_offset() - 1 {
                return Ok(());
            }
            if proposals.is_closed() {
                return Err(LeaderError::NotLeader);
            }
            progress.await;
        }
    }
}

/// Waits for the entries of the term to be durable, in the order of their
/// offsets, until `proposals` is closed and they all are: each advances the
/// head offset, and goes to the applier. An append that fails, or that the log
/// put at another offset, as when one before it failed, drops it and the
/// entries appended after it (see [`rewind`]).
pub(super) async fn make_durable(
    wal: Log,
    wal_failure: WalFailure,
    tracker: Rc<QuorumAckTracker>,
    proposals: Rc<Proposals>,
    runtime: Runtime,
    metrics: Rc<Metrics>,
) {
    while let Some(Appended { append, proposal }) = proposals.next_appended().await {
        let offset = proposal.offset;
        match appended_crc(append.await, offset) {
            Ok(_) => {
                tracker.advance_head_offset(offset);
                proposals.push(proposal);
            }
            Err(error) => {
                let durable = Durable {
                    wal: &wal,
                    wal_failure: &wal_failure,
                    tracker: &tracker,
                    proposals: &proposals,
                    runtime: &runtime,
                    metrics: &metrics,
                };
                durable.rewind(proposal, error).await;
            }
        }
        proposals.notify_progress();
    }
    proposals.end_durable();
}

struct Durable<'a> {
    wal: &'a Log,
    wal_failure: &'a WalFailure,
    tracker: &'a QuorumAckTracker,
    proposals: &'a Proposals,
    runtime: &'a Runtime,
    metrics: &'a Metrics,
}

impl Durable<'_> {
    /// Drops the entry of `proposal`, which failed to append with `error`,
    /// and the ones appended after it: the log gave them lower offsets than
    /// they hold. No proposal is appended meanwhile; their clients write
    /// again. The next proposal takes the offset of the failed one.
    async fn rewind(&self, proposal: Proposal, error: WalError) {
        let offset = proposal.offset;
        tracing::warn!(offset, %error, "Failed to append an entry: dropping the entries after it");
        self.proposals.set_rewinding(true);
        self.fail(proposal, LeaderError::Wal(error));
        while let Some(Appended { append, proposal }) = self.proposals.pop_appended() {
            let _ = append.await;
            self.fail(proposal, LeaderError::Rewinding);
        }
        if self.wal_failure.check().is_ok()
            && self.wal.head_offset() > offset
            && let Err(error) = self.wal.truncate_after(offset - 1).await
        {
            // The entries up to the head offset are the only durable ones,
            // so none of a quorum
            tracing::error!(
                offset,
                %error,
                "Failed to drop the entries after a failed append"
            );
        }
        self.tracker.rewind_next_offset(offset);
        self.proposals.set_rewinding(false);
    }

    fn fail(&self, proposal: Proposal, error: LeaderError) {
        let latency = self.runtime.now() - proposal.proposed_at;
        self.metrics.write_latency.record(latency);
        if let Some(answer) = proposal.answer {
            let _ = answer.send(Err(error));
        }
    }
}
