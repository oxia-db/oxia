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

//! The election of the leader of a term.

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
use super::split_filter;
use crate::controller::lead::session_manager::{Sessions, StoredSessions, read_sessions};
use crate::controller::term::Leadership;
use crate::error::ShardError;
use crate::quorum::Quorum;
use crate::replica::{Applying, Local, Replica};
use crate::rpc::rpc_provider::ReplicationRpc;
use crate::shard::{ShardRole, Storage};
use crate::sm::proposal::control_entry_value;
use crate::wal::ShardLog;

/// The value of a log entry with no operation: a write request without any, which only
/// advances the commit offset, as Go's `NoOpValue`.
pub(in crate::shard) const NO_OP_VALUE: &[u8] = &[0x0a, 0x02, 0x0a, 0x00];

/// The deletions of the ephemeral records whose session is gone that a new leader proposes
/// in one entry, as Go's `orphanedEphemeralsBatchSize`.
pub(super) const ORPHANED_EPHEMERALS_BATCH_SIZE: usize = 1000;

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Leader<F, R> {
    /// Leads the shard of `storage` in its term, as Go's `BecomeLeader`: it attaches the
    /// followers of `leadership`, commits the entries of the earlier terms, applies those
    /// that its database doesn't hold, and serves the clients from then on.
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
    pub(in crate::shard) async fn elect(
        storage: Storage<F, R>,
        leadership: &Leadership,
        cancelled: impl Future<Output = ()>,
    ) -> Result<Self, ShardError> {
        let head = storage.log.last_entry_id().await?;
        let tasks = Tasks::new(storage.env.runtime.clone(), storage.env.ctx.child_token());
        let (quorum, answers) = Quorum::new(
            tasks.ctx().child_token(),
            storage.clone(),
            head,
            leadership.replication_factor,
        );
        let mut applying = Applying::new(storage.clone()).answering(answers);
        let election = Election {
            storage: &storage,
            quorum: &quorum,
            leadership,
        };
        let stored_sessions = match election.run(&mut applying, cancelled).await {
            Ok(stored_sessions) => stored_sessions,
            Err(error) => {
                quorum.close().await;
                return Err(error);
            }
        };
        let env = &storage.env;
        let labels = labels_for_shard(&env.namespace, env.shard);
        let sessions = Rc::new(Sessions::new(env.runtime.clone(), &labels));
        let orphaned_ephemerals = sessions.initialize(stored_sessions);
        let leader = Leader {
            local: Replica::Local(Local::new(tasks.ctx().child_token(), applying)),
            quorum: Rc::new(quorum),
            storage,
            sessions,
            tasks,
        };
        if let Err(error) = leader.start(leadership, orphaned_ephemerals).await {
            leader.stop().await;
            return Err(error);
        }
        tracing::info!(
            namespace = leader.storage.env.namespace,
            shard = leader.storage.env.shard,
            term = leader.storage.term,
            "Started leading the shard"
        );
        Ok(leader)
    }

    /// Proposes what the leader has to, ahead of the writes of its term.
    async fn start(
        &self,
        leadership: &Leadership,
        orphaned_ephemerals: Vec<Vec<u8>>,
    ) -> Result<(), ShardError> {
        let applied_offset = self.storage.watches.applied_offset();
        self.enable_features(&leadership.features_supported).await?;
        self.delete_orphaned_ephemerals(orphaned_ephemerals).await;
        let expiry = Rc::clone(&self.sessions).expiry_loop(Rc::clone(&self.quorum));
        self.tasks.spawn(expiry);
        let filter = split_filter::run(Rc::clone(&self.quorum), applied_offset);
        self.tasks.spawn(filter);
        Ok(())
    }

    /// Enables the features that the ensemble supports, ahead of every write of the term:
    /// its entries are applied with the same ones throughout.
    async fn enable_features(&self, supported: &[EnumValue<Feature>]) -> Result<(), ShardError> {
        let enabled = self.storage.sm.features();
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
        let mut proposed = self.quorum.propose(|_| control_entry_value(request))?;
        self.quorum.durable(&mut proposed).await
    }

    /// Deletes the ephemeral records at `keys`, whose session is gone, in batches, without
    /// waiting for them to be applied. A failure is only logged: the next leader finds the
    /// records again.
    async fn delete_orphaned_ephemerals(&self, keys: Vec<Vec<u8>>) {
        if keys.is_empty() {
            return;
        }
        let env = &self.storage.env;
        tracing::info!(
            namespace = env.namespace,
            shard = env.shard,
            term = self.storage.term,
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
                term = self.storage.term,
                %error,
                "Failed to delete the ephemeral records of sessions that are gone"
            );
        }
    }
}

/// What an election works on, until the member leads.
struct Election<'a, F: Fs, R> {
    storage: &'a Storage<F, R>,
    quorum: &'a Quorum<F, R>,
    leadership: &'a Leadership,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Election<'_, F, R> {
    /// Commits the log, and applies it with `applying`. Returns the sessions that the
    /// database then holds.
    async fn run(
        &self,
        applying: &mut Applying<F, R>,
        cancelled: impl Future<Output = ()>,
    ) -> Result<StoredSessions, ShardError> {
        for follower in &self.leadership.followers {
            self.quorum.add_follower(follower).await?;
        }
        self.commit_log(cancelled).await?;
        let commit_offset = self.storage.watches.commit_offset();
        applying.apply_up_to(commit_offset).await?;
        let sessions = read_sessions(&self.storage.sm).await;
        let sessions = sessions.inspect_err(|error| {
            tracing::error!(
                namespace = self.storage.env.namespace,
                shard = self.storage.env.shard,
                term = self.storage.term,
                %error,
                "Failed to initialize session manager"
            );
        })?;
        self.check_features()?;
        Ok(sessions)
    }

    /// Commits every entry of the log. The votes for those of an earlier term don't: they
    /// are committed with an entry of this term after them.
    async fn commit_log(&self, cancelled: impl Future<Output = ()>) -> Result<(), ShardError> {
        let head_offset = self.quorum.head_offset();
        if head_offset <= self.storage.watches.applied_offset() {
            return Ok(());
        }
        let mut no_op = self.quorum.propose(|_| NO_OP_VALUE.to_vec())?;
        let mut commit = self.storage.watches.subscribe();
        let offset = u64::try_from(head_offset + 1).unwrap_or(0);
        tokio::select! {
            biased;
            () = commit.wait(offset) => Ok(()),
            // Nothing applies it yet: the log dropped it
            dropped = &mut no_op => dropped.map(drop),
            () = cancelled => Err(ShardError::Cancelled),
            () = self.storage.env.ctx.cancelled() => Err(ShardError::Closed),
        }
    }

    /// Checks that the ensemble supports the features that the database enabled: a member
    /// without them would apply the entries differently.
    fn check_features(&self) -> Result<(), ShardError> {
        let enabled = self.storage.sm.features();
        let enabled = enabled.iter().map(EnumValue::from);
        let features = feature::missing(enabled, &self.leadership.features_supported);
        if features.is_empty() {
            return Ok(());
        }
        let term = self.storage.term;
        tracing::warn!(
            namespace = self.storage.env.namespace,
            shard = self.storage.env.shard,
            term,
            missing = ?features,
            "Refusing to lead: the ensemble does not support features already enabled on the shard"
        );
        Err(ShardError::MissingFeatures { term, features })
    }
}

#[cfg(test)]
#[path = "../../test/shard/leader/election.rs"]
mod tests;
