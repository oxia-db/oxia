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

//! What a split child seeded with all the data of its parent does once it leads, from
//! `split_deferred_filter.go`: it deletes the records outside its hash range, through the
//! log, in steps (see [`DeferredSplitFilter`](oxia_db::DeferredSplitFilter)). None of it
//! runs on a shard that doesn't hold such records.

use std::rc::Rc;
use std::time::Duration;

use oxia_backoff::backoff::new_back_off;
use oxia_proto::proto::{ControlRequest, SplitFilterRequest};
use oxia_proto::replication::Feature;
use roble::Fs;

use crate::error::ShardError;
use crate::rpc::rpc_provider::ReplicationRpc;
use crate::shard::quorum::Quorum;
use crate::sm::proposal::control_entry_value;

pub(super) const SPLIT_FILTER_QUORUM_CHECK_INTERVAL: Duration = Duration::from_millis(100);

/// The bounds of a step of the deferred split filter, which every replica of the shard
/// applies like a write: the records it goes through, and the size of their entries, which
/// it reads.
const SPLIT_FILTER_STEP_RECORDS: u32 = 1000;
const SPLIT_FILTER_STEP_BYTES: u32 = 4 * 1024 * 1024;

/// Deletes the records that the shard holds outside its hash range since its split, if any,
/// while `quorum` leads. It first waits for a majority of the shard to hold the entries up
/// to `offset`, the last one applied when the leader was elected.
pub(super) async fn run<F: Fs + 'static, R: ReplicationRpc + 'static>(
    quorum: Rc<Quorum<F, R>>,
    offset: i64,
) {
    let storage = quorum.storage();
    if storage.sm.deferred_split_filter().is_none() {
        return;
    }
    let (env, term) = (&storage.env, storage.term);
    let feature = Feature::FEATURE_SPLIT_DEFERRED_FILTER;
    if !storage.sm.features().contains(feature) {
        // Only the members that support the feature can apply the steps: the child of a
        // split holds the records of its parent only when the term of the parent pins it
        tracing::error!(
            namespace = env.namespace,
            shard = env.shard,
            term,
            ?feature,
            "The shard holds records outside its hash range, but can't delete them without the feature"
        );
        return;
    }
    while !quorum.majority_holds(offset) {
        let sleep = oxia_rt::sleep(SPLIT_FILTER_QUORUM_CHECK_INTERVAL);
        if quorum.ctx().run_until_cancelled(sleep).await.is_none() {
            tracing::info!(
                namespace = env.namespace,
                shard = env.shard,
                term,
                "Stopped waiting for a majority of the shard to hold its entries: the node no longer leads the term"
            );
            return;
        }
    }
    delete_records(&quorum).await;
}

/// Deletes the records, as Go's `applyDeferredSplitFilter`: each step goes through a batch
/// of them, from where the previous one stopped, and the next one starts once it is
/// applied, until one reaches the last record. It stops with the term: the leader of a
/// later one goes on from there. A step that fails is retried, with a backoff.
pub(super) async fn delete_records<F: Fs + 'static, R: ReplicationRpc + 'static>(
    quorum: &Quorum<F, R>,
) {
    let storage = quorum.storage();
    let (env, term) = (&storage.env, storage.term);
    tracing::info!(
        namespace = env.namespace,
        shard = env.shard,
        term,
        "Deleting the records outside the hash range of the shard, held since its split"
    );
    // From the first failure of a step until one applies
    let mut back_off = None;
    while storage.sm.deferred_split_filter().is_some() {
        let Err(error) = delete_next_records(quorum).await else {
            back_off = None;
            continue;
        };
        let waits = back_off.get_or_insert_with(new_back_off);
        let retry_after = waits.next().unwrap_or_default();
        if !quorum.ctx().is_cancelled() {
            tracing::warn!(
                namespace = env.namespace,
                shard = env.shard,
                term,
                %error,
                ?retry_after,
                "Failed to delete records outside the hash range of the shard, retrying"
            );
        }
        let sleep = oxia_rt::sleep(retry_after);
        if quorum.ctx().run_until_cancelled(sleep).await.is_none() {
            tracing::info!(
                namespace = env.namespace,
                shard = env.shard,
                term,
                "Stopped deleting the records outside the hash range of the shard"
            );
            return;
        }
    }
    tracing::info!(
        namespace = env.namespace,
        shard = env.shard,
        term,
        "Deleted the records outside the hash range of the shard"
    );
}

/// Proposes a step of the filter, and waits for it to be applied.
pub(super) async fn delete_next_records<F: Fs + 'static, R: ReplicationRpc + 'static>(
    quorum: &Quorum<F, R>,
) -> Result<(), ShardError> {
    let step = SplitFilterRequest {
        max_records: SPLIT_FILTER_STEP_RECORDS,
        max_bytes: SPLIT_FILTER_STEP_BYTES,
        ..SplitFilterRequest::default()
    };
    let request = ControlRequest {
        value: step.into(),
        ..ControlRequest::default()
    };
    let proposed = quorum.propose(|_| control_entry_value(request))?;
    proposed.await.map(drop)
}

#[cfg(test)]
#[path = "../../test/shard/lead/split_filter/mod.rs"]
pub(crate) mod tests;
