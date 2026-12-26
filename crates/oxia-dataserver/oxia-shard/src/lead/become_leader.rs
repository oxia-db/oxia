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

//! How a fenced shard becomes the leader of its term.

use std::rc::Rc;

use buffa::EnumValue;
use oxia_async::Tasks;
use oxia_db::feature;
use oxia_metrics::labels_for_shard;
use oxia_proto::io::oxia::proto::v1::{DeleteRequest, WriteRequest};
use oxia_proto::proto::{ControlRequest, FeatureEnableRequest};
use oxia_proto::replication::Feature;
use roble::Fs;

use super::leader::Leader;
use super::session_manager::{Sessions, StoredSessions, read_sessions};
use super::{checksums, split_filter};
use crate::Storage;
use crate::error::ShardError;
use crate::lead::quorum::{FollowerHead, Proposal, Quorum};
use crate::replica::{Applying, Replica};
use crate::rpc::ReplicationRpc;
use crate::wal::ShardLog;

/// The deletions of the ephemeral records whose session is gone that a new leader proposes
/// in one entry, as Go's `orphanedEphemeralsBatchSize`.
pub(super) const ORPHANED_EPHEMERALS_BATCH_SIZE: usize = 1000;

/// The term that a fenced shard leads, and its followers.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Leadership {
    /// The term, which must be the shard's.
    pub term: i64,
    /// How many members of the shard, the leader with them, hold each entry.
    pub replication_factor: u32,
    /// The followers that the leader attaches first, in this order.
    pub followers: Vec<FollowerHead>,
    /// The features that every member of the ensemble supports.
    pub features_supported: Vec<EnumValue<Feature>>,
}

/// Leads the shard of `storage`, which is fenced, in its term, as Go's `BecomeLeader`: it
/// attaches the followers of `leadership`, commits the entries of the earlier terms, applies
/// those that its database doesn't hold, and serves the clients from then on.
///
/// # Errors
///
/// - Those of [`Quorum::add_follower`].
/// - [`ShardError::Cancelled`]: `cancelled` completed while the leader waited for its
///   followers to commit its entries, as the context of Go's call.
/// - [`ShardError::Closed`]: the shard closed meanwhile.
/// - [`ShardError::MissingFeatures`]: the database enabled features that the ensemble
///   doesn't support.
/// - Those of the database and of the log, and of an entry that doesn't apply.
pub(crate) async fn become_leader<F: Fs + 'static, R: ReplicationRpc + 'static>(
    storage: Storage<F, R>,
    leadership: &Leadership,
    cancelled: impl Future<Output = ()>,
) -> Result<Leader<F, R>, ShardError> {
    let head = storage.log.last_entry_id().await?;
    let env = Rc::clone(&storage.env);
    let tasks = Tasks::new(env.config.runtime.clone(), env.ctx.child_token());
    let (quorum, answers) = Quorum::new(
        tasks.ctx().child_token(),
        storage.clone(),
        head,
        leadership.replication_factor,
    );
    let mut applying = Applying::new(storage).answering(answers);
    let caught_up = catch_up(&quorum, &mut applying, leadership, cancelled).await;
    let stored_sessions = match caught_up {
        Ok(stored_sessions) => stored_sessions,
        Err(error) => {
            quorum.close().await;
            return Err(error);
        }
    };
    let labels = labels_for_shard(&env.namespace, env.shard);
    let sessions = Rc::new(Sessions::new(&labels));
    let orphaned_ephemerals = sessions.initialize(stored_sessions);
    let leader = Leader {
        replica: Replica::new(tasks.ctx().child_token(), applying),
        quorum: Rc::new(quorum),
        sessions,
        tasks,
    };
    if let Err(error) = leader.start(leadership, orphaned_ephemerals).await {
        leader.close().await;
        return Err(error);
    }
    tracing::info!(
        namespace = env.namespace,
        shard = env.shard,
        term = leader.replica.storage().term,
        "Started leading the shard"
    );
    Ok(leader)
}

/// Commits the log, once the followers of `leadership` are attached, and applies it with
/// `applying`. Returns the sessions that the database then holds.
async fn catch_up<F: Fs + 'static, R: ReplicationRpc + 'static>(
    quorum: &Quorum<F, R>,
    applying: &mut Applying<F, R>,
    leadership: &Leadership,
    cancelled: impl Future<Output = ()>,
) -> Result<StoredSessions, ShardError> {
    for follower in &leadership.followers {
        quorum.add_follower(follower).await?;
    }
    commit_log(quorum, cancelled).await?;
    let storage = quorum.storage();
    applying
        .apply_up_to(storage.offsets.commit_offset())
        .await?;
    let sessions = read_sessions(&storage.sm).await;
    let sessions = sessions.inspect_err(|error| {
        tracing::error!(
            namespace = storage.env.namespace,
            shard = storage.env.shard,
            term = storage.term,
            %error,
            "Failed to initialize session manager"
        );
    })?;
    check_features(storage, &leadership.features_supported)?;
    Ok(sessions)
}

/// Commits every entry of the log. The votes for those of an earlier term don't: they are
/// committed with an entry of this term after them.
async fn commit_log<F: Fs + 'static, R: 'static>(
    quorum: &Quorum<F, R>,
    cancelled: impl Future<Output = ()>,
) -> Result<(), ShardError> {
    let (storage, head_offset) = (quorum.storage(), quorum.head_offset());
    if head_offset <= storage.offsets.applied_offset() {
        return Ok(());
    }
    let mut no_op = quorum.propose(Proposal::NoOp)?;
    let mut commit = storage.offsets.subscribe();
    let offset = u64::try_from(head_offset + 1).unwrap_or(0);
    tokio::select! {
        biased;
        () = commit.wait(offset) => Ok(()),
        // Nothing applies it yet: the log dropped it
        dropped = &mut no_op => dropped.map(drop),
        () = cancelled => Err(ShardError::Cancelled),
        () = storage.env.ctx.cancelled() => Err(ShardError::Closed),
    }
}

/// Checks that the ensemble, which supports the features `supported`, supports those that
/// the database of `storage` enabled: a member without them would apply the entries
/// differently.
fn check_features<F: Fs + 'static, R>(
    storage: &Storage<F, R>,
    supported: &[EnumValue<Feature>],
) -> Result<(), ShardError> {
    let enabled = storage.sm.features();
    let features = feature::missing(enabled.iter().map(EnumValue::from), supported);
    if features.is_empty() {
        return Ok(());
    }
    let term = storage.term;
    tracing::warn!(
        namespace = storage.env.namespace,
        shard = storage.env.shard,
        term,
        missing = ?features,
        "Refusing to lead: the ensemble does not support features already enabled on the shard"
    );
    Err(ShardError::MissingFeatures { term, features })
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Leader<F, R> {
    /// Proposes what the leader has to, ahead of the writes of its term.
    async fn start(
        &self,
        leadership: &Leadership,
        orphaned_ephemerals: Vec<Vec<u8>>,
    ) -> Result<(), ShardError> {
        let storage = self.replica.storage();
        let applied_offset = storage.offsets.applied_offset();
        self.enable_features(&leadership.features_supported).await?;
        self.delete_orphaned_ephemerals(orphaned_ephemerals).await;
        let expiry = Rc::clone(&self.sessions).expiry_loop(Rc::clone(&self.quorum));
        self.tasks.spawn(expiry);
        if let Some(interval) = storage.env.config.checksum_interval {
            let records = checksums::run(Rc::clone(&self.quorum), interval);
            self.tasks.spawn(records);
        }
        let filter = split_filter::run(Rc::clone(&self.quorum), applied_offset);
        self.tasks.spawn(filter);
        Ok(())
    }

    /// Enables the features that the ensemble supports, ahead of every write of the term:
    /// its entries are applied with the same ones throughout.
    async fn enable_features(&self, supported: &[EnumValue<Feature>]) -> Result<(), ShardError> {
        let enabled = self.replica.storage().sm.features();
        let disabled =
            |f: &EnumValue<_>| feature::supported(*f).is_some_and(|f| !enabled.contains(f));
        let features: Vec<_> = supported.iter().copied().filter(disabled).collect();
        if features.is_empty() {
            return Ok(());
        }
        let enable = FeatureEnableRequest {
            features,
            ..FeatureEnableRequest::default()
        };
        let request = ControlRequest {
            value: enable.into(),
            ..ControlRequest::default()
        };
        let mut proposed = self.quorum.propose(Proposal::Control(request))?;
        self.quorum.durable(&mut proposed).await
    }

    /// Deletes the ephemeral records at `keys`, whose session is gone, in batches, without
    /// waiting for them to be applied. A failure is only logged: the next leader finds the
    /// records again.
    async fn delete_orphaned_ephemerals(&self, keys: Vec<Vec<u8>>) {
        if keys.is_empty() {
            return;
        }
        let storage = self.replica.storage();
        let env = &storage.env;
        tracing::info!(
            namespace = env.namespace,
            shard = env.shard,
            term = storage.term,
            count = keys.len(),
            "Deleting the ephemeral records of sessions that are gone"
        );
        let mut keys = keys.into_iter().peekable();
        let deleted = async {
            let mut last = None;
            while keys.peek().is_some() {
                let keys = keys.by_ref().take(ORPHANED_EPHEMERALS_BATCH_SIZE);
                let deletes = keys.map(|key| DeleteRequest {
                    key,
                    ..DeleteRequest::default()
                });
                last = Some(self.propose_write(WriteRequest {
                    shard: Some(env.shard),
                    deletes: deletes.collect(),
                    ..WriteRequest::default()
                })?);
            }
            if let Some(mut last) = last {
                // The log drops it with any before it
                self.quorum.durable(&mut last).await?;
            }
            Ok::<_, ShardError>(())
        };
        if let Err(error) = deleted.await {
            tracing::warn!(
                namespace = env.namespace,
                shard = env.shard,
                term = storage.term,
                %error,
                "Failed to delete the ephemeral records of sessions that are gone"
            );
        }
    }
}
