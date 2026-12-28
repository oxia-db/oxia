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

use std::cell::Cell;
use std::rc::Rc;

use buffa::EnumValue;
use oxia_async::{CancellationToken, Tasks};
use oxia_db::{Database, DatabaseReader, Db, DbReader, StoredSessions, feature};
use oxia_proto::io::oxia::proto::v1::{DeleteRequest, WriteRequest};
use oxia_proto::proto::{ControlRequest, FeatureEnableRequest};
use oxia_proto::replication::Feature;
use roble::Fs;

use super::leader::Leader;
use super::session::Sessions;
use super::{LeaderReader, Serving};
use super::{checksums, split_filter};
use crate::Shard;
use crate::error::ShardError;
use crate::log::LogReader;
use crate::replication::ReplicationProvider;
use crate::shard::CurrentState;
use crate::state::apply_committed::{ApplyWorker, Applying};
use crate::state::leader::quorum::{FollowerHead, Proposal, ProposalWriter, Quorum};
use crate::state::state::check_term;
use crate::state::{Outcome, ShardState, State};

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

/// Leads the shard, which is in `state`, in its term, as Go's `BecomeLeader`: it
/// attaches the followers of `leadership`, commits the entries of the earlier terms, applies
/// those that its database doesn't hold, and serves the clients from then on. On a failure, the
/// shard is fenced again. It waits for the followers as long as `ctx` lasts, as Go's with the
/// context of its call.
///
/// # Errors
///
/// - [`ShardError::TermInvalid`]: the term of `leadership` isn't the one of the shard.
/// - Those of [`Quorum::add_follower`].
/// - [`ShardError::Cancelled`]: `ctx` was cancelled while the leader waited for its followers to
///   commit its entries.
/// - [`ShardError::EnsembleFeaturesMissing`]: the database enabled features that the ensemble
///   doesn't support.
/// - Those of the database and of the log, and of an entry that doesn't apply.
pub(crate) async fn become_leader<F: Fs + 'static, R: ReplicationProvider + 'static>(
    ctx: &CancellationToken,
    shard: &Shard<F, R>,
    state: ShardState<F, R>,
    leadership: &Leadership,
) -> Outcome<F, R, ()> {
    if let Err(error) = check_term(leadership.term, state.term()) {
        return state.refuse(error);
    }
    let (log, mut db, commit) = state.stop().await;
    let head = match log.reader().last_entry_id().await {
        Ok(head) => head,
        Err(error) => {
            let files = (log, db, commit);
            return (
                CurrentState::Open(ShardState::new(shard, files)),
                Err(error),
            );
        }
    };
    let (term, reader) = (db.reader().term().number, log.reader().clone());
    let committed = commit.committed().clone();
    let tasks = Tasks::new(shard.inner.tasks.ctx().child_token());
    let (quorum, writes) = Quorum::new(
        tasks.ctx().child_token(),
        shard,
        term,
        (log, commit),
        head,
        leadership.replication_factor,
    );
    let mut applying = Applying::new(shard, term, &reader, &committed).finishing(writes);
    let caught_up = catch_up(
        ctx,
        shard,
        &reader,
        &mut db,
        &quorum,
        &mut applying,
        leadership,
    );
    let stored_sessions = match caught_up.await {
        Ok(stored_sessions) => stored_sessions,
        Err(error) => {
            let (log, commit) = quorum.close().await;
            let files = (log, db, commit);
            return (
                CurrentState::Open(ShardState::new(shard, files)),
                Err(error),
            );
        }
    };
    let StoredSessions {
        sessions,
        orphaned_records,
    } = stored_sessions;
    let quorum = Rc::new(quorum);
    let ctx = tasks.ctx().child_token();
    let sessions = Sessions::new(ctx, shard, Rc::clone(&quorum), sessions);
    let worker = ApplyWorker::new(tasks.ctx().child_token(), applying, db);
    let ctx = tasks.ctx().clone();
    let serving = Serving {
        reader: LeaderReader::new(ctx, shard.inner.id, &worker.reader, &quorum.committed),
        quorum,
        sessions: Rc::new(sessions),
        is_frozen: Cell::default(),
    };
    let leader = Leader {
        shard: shard.clone(),
        worker,
        serving: Rc::new(serving),
        tasks,
    };
    if let Err(error) = leader.start(leadership, orphaned_records).await {
        let files = leader.close().await;
        return (
            CurrentState::Open(ShardState::new(shard, files)),
            Err(error),
        );
    }
    tracing::info!(
        namespace = shard.inner.namespace,
        shard = shard.inner.id,
        term,
        "Started leading the shard"
    );
    (CurrentState::Open(leader.into()), Ok(()))
}

/// Commits `log`, once the followers of `leadership` are attached, and applies it to `db` with
/// `applying`. Returns the sessions that the database then holds.
async fn catch_up<F: Fs + 'static, R: ReplicationProvider + 'static>(
    ctx: &CancellationToken,
    shard: &Shard<F, R>,
    log: &LogReader,
    db: &mut Db<F>,
    quorum: &Quorum<F, R>,
    applying: &mut Applying<F, R>,
    leadership: &Leadership,
) -> Result<StoredSessions, ShardError> {
    for follower in &leadership.followers {
        quorum.add_follower(ctx, follower, db.reader()).await?;
    }
    commit_log(ctx, log, quorum).await?;
    applying.apply_up_to(db, quorum.committed.get()).await?;
    let sessions = db.reader().sessions().await;
    let sessions = sessions.inspect_err(|error| {
        tracing::error!(
            namespace = shard.inner.namespace,
            shard = shard.inner.id,
            term = quorum.term(),
            %error,
            "Failed to initialize session manager"
        );
    })?;
    check_features(shard, db.reader(), &leadership.features_supported)?;
    Ok(sessions)
}

/// Commits every entry of `log`. The votes for those of an earlier term don't: they
/// are committed with an entry of this term after them.
async fn commit_log<F: Fs + 'static, R: ReplicationProvider + 'static>(
    ctx: &CancellationToken,
    log: &LogReader,
    quorum: &Quorum<F, R>,
) -> Result<(), ShardError> {
    let head_offset = log.durable_offset();
    if head_offset <= log.applied_offset() {
        return Ok(());
    }
    if ctx.is_cancelled() {
        // The quorum may have ended too: it would only say that the member doesn't lead
        return Err(ShardError::Cancelled);
    }
    let no_op = quorum.write(Proposal::NoOp).await?;
    let mut commit = quorum.committed.subscribe();
    tokio::select! {
        biased;
        () = commit.wait(head_offset + 1) => Ok(()),
        // Ahead of the no-op, which a shard that closes drops too
        () = ctx.cancelled() => Err(ShardError::Cancelled),
        // Nothing applies it yet: the log dropped it
        dropped = no_op => dropped.map(drop),
    }
}

/// Checks that the ensemble, which supports the features `supported`, supports those that
/// the database `db` enabled: a member without them would apply the entries
/// differently.
fn check_features<F: Fs + 'static, R: ReplicationProvider + 'static>(
    shard: &Shard<F, R>,
    db: &DbReader<F>,
    supported: &[EnumValue<Feature>],
) -> Result<(), ShardError> {
    let enabled = db.features();
    let features = feature::missing(enabled.iter().map(EnumValue::from), supported);
    if features.is_empty() {
        return Ok(());
    }
    let term = db.term().number;
    tracing::warn!(
        namespace = shard.inner.namespace,
        shard = shard.inner.id,
        term,
        missing = ?features,
        "Refusing to lead: the ensemble does not support features already enabled on the shard"
    );
    Err(ShardError::EnsembleFeaturesMissing { term, features })
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Leader<F, R> {
    /// Proposes what the leader has to, ahead of the writes of its clients.
    async fn start(
        &self,
        leadership: &Leadership,
        orphaned_ephemerals: Vec<Vec<u8>>,
    ) -> Result<(), ShardError> {
        let (shard, db) = (&self.shard, &self.worker.reader);
        let applied_offset = self.serving.quorum.reader.applied_offset();
        self.enable_features(&leadership.features_supported).await?;
        self.delete_orphaned_ephemerals(orphaned_ephemerals).await;
        if let Some(interval) = shard.inner.config.checksum_interval {
            let records =
                checksums::record_checksums(Rc::clone(&self.serving.quorum), db.clone(), interval);
            self.tasks.spawn(records);
        }
        let filter = split_filter::filter_split_child(
            Rc::clone(&self.serving.quorum),
            db.clone(),
            applied_offset,
        );
        self.tasks.spawn(filter);
        Ok(())
    }

    /// Enables the features that the ensemble supports, ahead of every write of the term:
    /// its entries are applied with the same ones throughout.
    async fn enable_features(&self, supported: &[EnumValue<Feature>]) -> Result<(), ShardError> {
        let enabled = self.worker.reader.features();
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
        let enabled = self
            .serving
            .quorum
            .write(Proposal::Control(request))
            .await?;
        self.serving.quorum.durable(enabled).await
    }

    /// Deletes the ephemeral records at `keys`, whose session is gone, in batches, without
    /// waiting for them to be applied. A failure is only logged: the next leader finds the
    /// records again.
    async fn delete_orphaned_ephemerals(&self, keys: Vec<Vec<u8>>) {
        if keys.is_empty() {
            return;
        }
        let (shard, term) = (&self.shard, self.serving.quorum.term());
        tracing::info!(
            namespace = shard.inner.namespace,
            shard = shard.inner.id,
            term,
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
                let request = WriteRequest {
                    shard: Some(shard.inner.id),
                    deletes: deletes.collect(),
                    ..WriteRequest::default()
                };
                last = Some(
                    self.serving
                        .quorum
                        .propose(Proposal::Write(request))
                        .await?,
                );
            }
            if let Some(last) = last {
                // The log drops it with any before it
                self.serving.quorum.durable(last).await?;
            }
            Ok::<_, ShardError>(())
        };
        if let Err(error) = deleted.await {
            tracing::warn!(
                namespace = shard.inner.namespace,
                shard = shard.inner.id,
                term,
                %error,
                "Failed to delete the ephemeral records of sessions that are gone"
            );
        }
    }
}
