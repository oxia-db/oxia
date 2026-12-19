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
//! (see [`DeferredSplitFilter`](crate::db::DeferredSplitFilter)). None of it
//! runs on a shard that doesn't hold such records.
//!
//! Not ported yet: the wait for a majority of the shard to hold the entries of
//! the leader before the first step (Go's `waitForSplitFilterQuorum`), which
//! comes in a later change. A leader without followers holds them alone.

use buffa::Message;
use oxia_common::time::backoff::new_back_off;
use oxia_proto::proto::{ControlRequest, LogEntryValue, SplitFilterRequest};
use oxia_proto::replication::{Feature, ServingStatus};
use roble::Fs;
use tokio::sync::oneshot;

use super::{LeaderController, LeaderError};
use crate::rpc::rpc_provider::ReplicationRpc;

/// The bounds of a step of the deferred split filter, which every replica of
/// the shard applies like a write: the records it goes through, and the size of
/// their entries, which it reads.
const SPLIT_FILTER_STEP_RECORDS: u32 = 1000;
const SPLIT_FILTER_STEP_BYTES: u32 = 4 * 1024 * 1024;

impl<F: Fs + 'static, R: ReplicationRpc + 'static> LeaderController<F, R> {
    /// Starts deleting, in a task, the records that the shard holds outside
    /// its hash range since its split, if any, while it leads `term`, as Go's
    /// `startDeferredSplitFilter`. The caller holds the gate.
    pub(super) fn start_deferred_split_filter(&self, term: i64) {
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
        self.runtime
            .spawn(async move {
                let Some(lc) = this.upgrade() else { return };
                lc.apply_deferred_split_filter(term).await;
            })
            .detach();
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
                    let retry_after = back_off.next().unwrap_or_default();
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

#[cfg(test)]
#[path = "split_deferred_filter/tests.rs"]
mod tests;
