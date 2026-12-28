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

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use buffa::EnumValue;
use oxia_async::{CancellationToken, Tasks};
use oxia_ds_db::{Database, DatabaseReader, Db, DbReader, StoredSessions, feature};
use oxia_proto::io::oxia::proto::v1::{DeleteRequest, WriteRequest};
use oxia_proto::proto::{ControlRequest, FeatureEnableRequest};
use oxia_proto::replication::Feature;
use roble::Fs;
use tokio::sync::Mutex;

use super::leader::{Leader, LeaderInner, Running};
use super::session::Sessions;
use super::{checksums, split_filter};
use crate::Shard;
use crate::error::ShardError;
use crate::log::Log;
use crate::replication::ReplicationProvider;
use crate::state::apply_committed::{ApplyWorker, Applying};
use crate::state::leader::quorum::{FollowerHead, Proposal, ProposalWriter, Quorum};
use crate::state::storage::Storage;
use crate::traits::ShardLifecycle;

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

/// Has `shard`, whose state has closed and left `storage`, lead its term, as Go's `BecomeLeader`: it
/// attaches the followers of `leadership`, commits the entries of the earlier terms, applies
/// those that its database doesn't hold, and serves the clients from then on. On a failure, the
/// shard is fenced again. It waits for the followers as long as `ctx` lasts, which ends with its call, and as a
/// later term comes, and no longer than the shard is open.
///
/// # Errors
///
/// - Those of [`Quorum::add_follower`].
/// - [`ShardError::Cancelled`]: `ctx` was cancelled while the leader waited for its followers to
///   commit its entries.
/// - [`ShardError::EnsembleFeaturesMissing`]: the database enabled features that the ensemble
///   doesn't support.
/// - Those of the database and of the log, and of an entry that doesn't apply.
pub(crate) async fn become_leader<F: Fs + 'static, R: ReplicationProvider + 'static>(
    ctx: &CancellationToken,
    shard: &Shard<F, R>,
    storage: Storage<F>,
    leadership: &Leadership,
) -> Result<(), ShardError> {
    let head = match storage.log.last_entry_id().await {
        Ok(head) => head,
        Err(error) => {
            shard.become_fenced(storage);
            return Err(error);
        }
    };
    let heard = storage.commit.heard();
    let Storage {
        log,
        mut db,
        commit,
    } = storage;
    let config = db.reader().term();
    let term = config.number;
    let committed = commit.committed().clone();
    let tasks = Tasks::new(shard.inner.tasks.ctx().child_token());
    let (quorum, writes) = Quorum::new(
        tasks.ctx().child_token(),
        shard,
        term,
        &log,
        commit,
        head,
        leadership.replication_factor,
    );
    let mut applying = Applying::new(shard, term, &log, &committed).finishing(writes);
    let caught_up = catch_up(
        ctx,
        shard,
        &log,
        &mut db,
        &quorum,
        &mut applying,
        leadership,
    );
    let StoredSessions {
        sessions,
        orphaned_records,
    } = match caught_up.await {
        Ok(stored_sessions) => stored_sessions,
        Err(error) => {
            let commit = quorum.close().await?;
            shard.become_fenced(Storage { log, db, commit });
            // The quorum ends first as the shard closes, and only says that the member doesn't lead
            return Err(if shard.inner.tasks.is_closing() {
                ShardError::Closed
            } else {
                error
            });
        }
    };
    let quorum = Rc::new(quorum);
    let sessions = Sessions::new(
        tasks.ctx().child_token(),
        shard,
        Rc::clone(&quorum),
        sessions,
    );
    let worker = ApplyWorker::new(tasks.ctx().child_token(), applying, db);
    let leader = LeaderInner {
        shard: shard.clone(),
        term,
        log,
        quorum,
        sessions,
        joins: Mutex::default(),
        is_frozen: Cell::default(),
        notifications_enabled: config.config.notifications_enabled,
        running: RefCell::new(Some(Running { worker, tasks })),
    };
    let leader = Leader {
        inner: Rc::new(leader),
    };
    if let Err(error) = leader.start(leadership, orphaned_records).await {
        let mut storage = leader.close().await?;
        // It never led: it still knows what the leaders before told it
        storage.commit.hear(heard);
        shard.become_fenced(storage);
        return Err(error);
    }
    tracing::info!(
        namespace = shard.inner.namespace,
        shard = shard.inner.id,
        term,
        "Started leading the shard"
    );
    shard.become_leading(leader);
    Ok(())
}

/// Commits `log`, once the followers of `leadership` are attached, and applies it to `db` with
/// `applying`. Returns the sessions that the database then holds.
async fn catch_up<F: Fs + 'static, R: ReplicationProvider + 'static>(
    ctx: &CancellationToken,
    shard: &Shard<F, R>,
    log: &Log,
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
    log: &Log,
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
        // The shard closes
        () = quorum.ctx().cancelled() => Err(ShardError::Closed),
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
        let (quorum, db) = (&self.inner.quorum, self.db()?);
        let applied_offset = self.inner.log.applied_offset();
        self.enable_features(&db, &leadership.features_supported)
            .await?;
        self.delete_orphaned_ephemerals(orphaned_ephemerals).await;
        let running = self.inner.running.borrow();
        let tasks = &running.as_ref().ok_or(ShardError::Closed)?.tasks;
        if let Some(interval) = self.inner.shard.inner.config.checksum_interval {
            let records = checksums::record_checksums(Rc::clone(quorum), db.clone(), interval);
            tasks.spawn(records);
        }
        let filter = split_filter::filter_split_child(Rc::clone(quorum), db, applied_offset);
        tasks.spawn(filter);
        Ok(())
    }

    /// Enables the features that the ensemble supports, ahead of every write of the term:
    /// its entries are applied with the same ones throughout.
    async fn enable_features(
        &self,
        db: &DbReader<F>,
        supported: &[EnumValue<Feature>],
    ) -> Result<(), ShardError> {
        let enabled = db.features();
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
        let enabled = self.inner.quorum.write(Proposal::Control(request)).await?;
        self.inner.quorum.durable(enabled).await
    }

    /// Deletes the ephemeral records at `keys`, whose session is gone, in batches, without
    /// waiting for them to be applied. A failure is only logged: the next leader finds the
    /// records again.
    async fn delete_orphaned_ephemerals(&self, keys: Vec<Vec<u8>>) {
        if keys.is_empty() {
            return;
        }
        let (shard, term) = (&self.inner.shard, self.inner.term);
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
                last = Some(self.inner.quorum.propose(Proposal::Write(request)).await?);
            }
            if let Some(last) = last {
                // The log drops it with any before it
                self.inner.quorum.durable(last).await?;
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
