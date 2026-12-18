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

//! What a split child seeded with all the data of its parent does until it
//! deletes the records outside its hash range, from `split_deferred_filter.go`
//! (see [`DeferredSplitFilter`]). None of it runs on a shard that doesn't hold
//! such records.

use std::rc::Rc;
use std::time::Duration;

use buffa::Message;
use oxia_common::time::backoff::new_back_off;
use oxia_proto::proto::{ControlRequest, LogEntryValue, SplitFilterRequest};
use oxia_proto::replication::{Feature, ServingStatus};
use roble::Fs;
use tokio::sync::oneshot;

use super::{LeaderController, LeaderError};
use crate::db::{DeferredSplitFilter, PrefixIter};
use crate::rpc::rpc_provider::ReplicationRpc;

/// How often the leader checks whether a majority of the shard holds its
/// entries (see [`LeaderController::wait_for_split_filter_quorum`]).
const SPLIT_FILTER_QUORUM_CHECK_INTERVAL: Duration = Duration::from_millis(100);

/// The bounds of a step of the deferred split filter, which every replica of
/// the shard applies like a write: the records it goes through, and the size of
/// their entries, which it reads.
const SPLIT_FILTER_STEP_RECORDS: u32 = 1000;
const SPLIT_FILTER_STEP_BYTES: u32 = 4 * 1024 * 1024;

impl<F: Fs + 'static, R: ReplicationRpc + 'static> LeaderController<F, R> {
    /// Starts deleting, in a task, the records that the shard holds outside
    /// its hash range since its split, if any, while it leads `term`, as Go's
    /// `startDeferredSplitFilter`. `commit_offset` is the one of the database
    /// when it was elected: the task first waits for a majority of the shard
    /// to hold the entries up to it. The caller holds the gate.
    pub(super) fn start_deferred_split_filter(&self, term: i64, commit_offset: i64) {
        let db = self
            .db()
            .ok()
            .filter(|db| db.deferred_split_filter().is_some());
        let Some(db) = db else {
            return;
        };
        if !db
            .features()
            .contains(Feature::FEATURE_SPLIT_DEFERRED_FILTER)
        {
            // Only the members that support the feature can apply the steps:
            // the child of a split holds the records of its parent only when
            // the term of the parent pins it
            tracing::error!(
                namespace = self.namespace,
                shard = self.shard,
                term,
                feature = ?Feature::FEATURE_SPLIT_DEFERRED_FILTER,
                "The shard holds records outside its hash range, but can't delete them without the feature"
            );
            return;
        }
        let this = self.this.clone();
        let runtime = self.runtime.clone();
        self.runtime
            .spawn(async move {
                let lc = wait_for_split_filter_quorum(&this, &runtime, term, commit_offset).await;
                if let Some(lc) = lc {
                    lc.apply_deferred_split_filter(term).await;
                }
            })
            .detach();
    }

    /// Whether a majority of the shard, the leader included, holds the entries
    /// up to `offset`, and whether the node still leads `term`, as Go's
    /// `splitFilterQuorum`.
    fn split_filter_quorum(&self, term: i64, offset: i64) -> (bool, bool) {
        let state = self.state.borrow();
        if state.status != ServingStatus::LEADER || state.term != term {
            return (false, false);
        }
        let holders = 1 + state
            .followers
            .values()
            .filter(|follower| follower.ack_offset() >= offset)
            .count();
        (holders > state.replication_factor as usize / 2, true)
    }

    /// Deletes, through the log, the records that the shard holds outside its
    /// hash range since its split, as Go's `applyDeferredSplitFilter`: each
    /// step goes through a batch of records, from where the previous one
    /// stopped, and the next one starts once it is applied, until one reaches
    /// the last record. It stops when the node stops leading `term`: the
    /// leader of a later term goes on from there. A step that fails is
    /// retried, with a backoff.
    async fn apply_deferred_split_filter(&self, term: i64) {
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            term,
            "Deleting the records outside the hash range of the shard, held since its split"
        );
        let mut back_off = new_back_off(&self.runtime);
        loop {
            let (pending, leading) = self.split_filter_pending(term);
            if !leading {
                tracing::info!(
                    namespace = self.namespace,
                    shard = self.shard,
                    term,
                    "Stopped deleting the records outside the hash range of the shard"
                );
                return;
            }
            if !pending {
                tracing::info!(
                    namespace = self.namespace,
                    shard = self.shard,
                    term,
                    "Deleted the records outside the hash range of the shard"
                );
                return;
            }
            match self.propose_split_filter_step(term).await {
                Ok(()) => back_off = new_back_off(&self.runtime),
                Err(error) => {
                    let retry_after = back_off.next().expect("the backoff never ends");
                    tracing::warn!(
                        namespace = self.namespace,
                        shard = self.shard,
                        term,
                        %error,
                        ?retry_after,
                        "Failed to delete records outside the hash range of the shard, retrying"
                    );
                    self.runtime.sleep(retry_after).await;
                }
            }
        }
    }

    /// Proposes a step of the deferred split filter in `term`, and waits for
    /// it to be applied.
    async fn propose_split_filter_step(&self, term: i64) -> Result<(), LeaderError> {
        let value = LogEntryValue {
            value: ControlRequest {
                value: SplitFilterRequest {
                    max_records: SPLIT_FILTER_STEP_RECORDS,
                    max_bytes: SPLIT_FILTER_STEP_BYTES,
                    ..SplitFilterRequest::default()
                }
                .into(),
                ..ControlRequest::default()
            }
            .into(),
            ..LogEntryValue::default()
        }
        .encode_to_vec();
        let (answer, answered) = oneshot::channel();
        let offset = {
            let _role = self.role.read().await;
            if self.term() != term {
                return Err(LeaderError::NotLeader);
            }
            self.propose(|_| value, Some(answer)).await?
        };
        self.sync().await?;
        answered
            .await
            .unwrap_or(Err(LeaderError::NotApplied { offset }))
            .map(drop)
    }

    /// Whether the shard still holds records outside its hash range since its
    /// split, and whether the node still leads `term`, as Go's
    /// `splitFilterPending`.
    fn split_filter_pending(&self, term: i64) -> (bool, bool) {
        let state = self.state.borrow();
        if state.status != ServingStatus::LEADER || state.term != term {
            return (false, false);
        }
        let pending = self
            .db()
            .is_ok_and(|db| db.deferred_split_filter().is_some());
        (pending, true)
    }
}

/// Waits until a majority of the shard, the leader included, holds the entries
/// up to `offset`, those the leader had when elected, as Go's
/// `waitForSplitFilterQuorum`: a step that can't be committed would hold back
/// the next election of the shard, which must commit it, such as while the
/// followers that missed the split install a snapshot of the child. Returns
/// the leader, while the node leads `term`.
async fn wait_for_split_filter_quorum<F: Fs + 'static, R: ReplicationRpc + 'static>(
    lc: &std::rc::Weak<LeaderController<F, R>>,
    runtime: &oxia_runtime::Runtime,
    term: i64,
    offset: i64,
) -> Option<Rc<LeaderController<F, R>>> {
    loop {
        let controller = lc.upgrade()?;
        match controller.split_filter_quorum(term, offset) {
            (true, true) => return Some(controller),
            (_, false) => {
                tracing::info!(
                    namespace = controller.namespace,
                    shard = controller.shard,
                    term,
                    "Stopped waiting for a majority of the shard to hold its entries: the node no longer leads the term"
                );
                return None;
            }
            (false, true) => {}
        }
        drop(controller);
        runtime.sleep(SPLIT_FILTER_QUORUM_CHECK_INTERVAL).await;
    }
}

/// Makes `it`, an iterator over the entries of a secondary index, skip the
/// entries of the records that the shard holds but doesn't keep, by `filter`,
/// the deferred split filter of the shard when it made it, as Go's
/// `keptIndexEntries`: the records of a split child outside its hash range,
/// until it deletes them. It doesn't skip the entries from `end` on, if not
/// empty, which the reads of the index don't go past. On any other shard,
/// `filter` is none, and it skips none.
pub(crate) fn kept_index_entries<F: Fs>(
    filter: Option<Rc<DeferredSplitFilter>>,
    it: &mut PrefixIter<F>,
    end: &[u8],
) {
    it.keep_index_entries(filter, end);
}

#[cfg(test)]
#[path = "split_deferred_filter/tests.rs"]
pub(crate) mod tests;
