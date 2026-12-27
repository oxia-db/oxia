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

//! A shard between two leaders, [`Fenced`]. A new term [fences](fence) it, whatever it did in the
//! one before, and it stays so until it leads the term, or follows its leader:
//!
//! - it takes no entry, and tells the coordinator where its log ends, its [`FencedHead`];
//! - it still applies the entries that it knows are committed;
//! - it [drops](truncate) those that the leader of the term doesn't have,
//!   when the leader asks.

use std::rc::Rc;

use buffa::EnumValue;
use oxia_async::{CancellationToken, Promise};
use oxia_db::{
    Database, DatabaseReader, DbReader, INVALID_OFFSET, INVALID_TERM, Term, TermConfig, feature,
};
use oxia_proto::replication::{EntryId, Feature};
use roble::Fs;

use crate::change::Stream;
use crate::context::ShardContext;
use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::state::apply_committed::{ApplyWorker, Applying};
use crate::state::follower::{Follower, snapshot};
use crate::state::leader;
use crate::state::{CommitOffset, Outcome, ShardRole, ShardState};
use crate::storage;
use crate::storage::OpenFiles;
use crate::storage::log::Log;
use crate::{Leadership, NewTermConfig, SplitRange};

/// Where the log of a shard ends once it is fenced in a new term, which the
/// coordinator elects the leader from.
#[derive(Clone, Debug, PartialEq)]
pub struct FencedHead {
    /// The term that the shard is fenced in.
    pub term: i64,
    /// The last entry of the log, synced.
    pub head_entry_id: EntryId,
    /// The features that the database enabled.
    pub features_enabled: Vec<EnumValue<Feature>>,
    /// The offset up to which the entries are committed: those up to it, and
    /// up to the head, are. The leader doesn't truncate the shard below it.
    pub commit_offset: i64,
}

/// A shard in a term that has no leader yet, as far as this member knows: it takes no
/// entry, and tells the coordinator where its log ends. It still applies the entries that
/// it knows are committed.
pub(crate) struct Fenced<F: Fs, R> {
    shard_ctx: Rc<ShardContext<F, R>>,
    log: Log,
    commit: CommitOffset,
    worker: ApplyWorker<F>,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Fenced<F, R> {
    /// The shard of `files`, whose role ended, or that just opened.
    pub(crate) fn new(shard_ctx: Rc<ShardContext<F, R>>, files: OpenFiles<F>) -> Self {
        let (log, db, commit) = files;
        let term = db.reader().term().number;
        shard_ctx.become_fenced(term, log.reader().clone());
        let ctx = shard_ctx.tasks.ctx().child_token();
        let applying = Applying::new(&shard_ctx, term, log.reader(), commit.committed());
        let worker = ApplyWorker::new(ctx, applying, db);
        Fenced {
            shard_ctx,
            log,
            commit,
            worker,
        }
    }

    /// Where the log ends, for the election, and what is known to be committed: the leader
    /// of the term doesn't truncate the shard below it.
    async fn head(&self) -> Result<FencedHead, ShardError> {
        let (shard_ctx, reader, term) = (&self.shard_ctx, self.log.reader(), self.term());
        let mut head_entry_id = reader.last_entry_id().await?;
        if head_entry_id.offset == INVALID_OFFSET {
            // A log without an entry, as after a snapshot, ends where the database does, at an
            // entry of no term
            head_entry_id.offset = reader.applied_offset();
        }
        let commit_offset = self.commit.committed().get().max(self.commit.heard());
        tracing::info!(
            namespace = shard_ctx.namespace(),
            shard = shard_ctx.id,
            term,
            head_term = head_entry_id.term,
            head_offset = head_entry_id.offset,
            commit_offset,
            "Shard successfully initialized in new term"
        );
        let features = self.worker.reader.features();
        Ok(FencedHead {
            term,
            head_entry_id,
            features_enabled: features.iter().map(EnumValue::from).collect(),
            commit_offset,
        })
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardRole<F, R> for Fenced<F, R> {
    fn shard_ctx(&self) -> &Rc<ShardContext<F, R>> {
        &self.shard_ctx
    }

    fn reader(&self) -> &DbReader<F> {
        &self.worker.reader
    }

    async fn stop(self) -> OpenFiles<F> {
        (self.log, self.worker.stop().await, self.commit)
    }

    async fn new_term(
        self,
        term: i64,
        config: Option<&NewTermConfig>,
    ) -> Outcome<F, R, FencedHead> {
        if let Err(error) = check_new_term(&self, term, config) {
            return (Some(self.into()), Err(error));
        }
        let shard_ctx = Rc::clone(&self.shard_ctx);
        let files = self.stop().await;
        fence(shard_ctx, files, term, config).await
    }

    async fn become_leader(
        self,
        ctx: &CancellationToken,
        leadership: &Leadership,
    ) -> Outcome<F, R, ()> {
        if let Err(error) = self.check_term(leadership.term) {
            return (Some(self.into()), Err(error));
        }
        let shard_ctx = Rc::clone(&self.shard_ctx);
        let files = self.stop().await;
        leader::become_leader(ctx, shard_ctx, files, leadership).await
    }

    async fn truncate(mut self, term: i64, head_offset: i64) -> Outcome<F, R, i64> {
        if let Err(error) = self.check_term(term) {
            return (Some(self.into()), Err(error));
        }
        match truncate(&mut self.log, &self.shard_ctx, head_offset).await {
            Ok(head_offset) => {
                let shard_ctx = Rc::clone(&self.shard_ctx);
                let files = self.stop().await;
                let follower = Follower::new(shard_ctx, files, None);
                follower.shard_ctx().become_follower();
                (Some(follower.into()), Ok(head_offset))
            }
            Err(error) => (Some(self.into()), Err(error)),
        }
    }

    async fn replicate(
        self,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Outcome<F, R, Promise<Result<(), ShardError>>> {
        if term != INVALID_TERM
            && let Err(error) = self.check_term(term)
        {
            return (Some(self.into()), Err(error));
        }
        let shard_ctx = Rc::clone(&self.shard_ctx);
        let files = self.stop().await;
        let mut follower = Follower::new(shard_ctx, files, split);
        let ended = follower.follow(stream);
        (Some(follower.into()), Ok(ended))
    }

    async fn install_snapshot(
        self,
        ctx: &CancellationToken,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Outcome<F, R, ()> {
        snapshot::install(ctx, self, term, split, stream).await
    }
}

/// Fences the shard of `files`, whose role ended, in `term`, with `config`, once they
/// are [checked](check_new_term).
///
/// The database takes the key sorting of the term: one that a stream of the leader
/// opened, before the first term, sorts its keys hierarchically. If it can't, it stays
/// as it was, for the next new term to convert.
pub(crate) async fn fence<F: Fs + 'static, R: ReplicationProvider + 'static>(
    shard_ctx: Rc<ShardContext<F, R>>,
    files: OpenFiles<F>,
    term: i64,
    config: Option<&NewTermConfig>,
) -> Outcome<F, R, FencedHead> {
    let (mut log, mut db, mut commit) = files;
    let current = db.reader().key_sorting();
    let key_sorting = config.and_then(|config| config.key_sorting);
    if let Some(key_sorting) = key_sorting.filter(|wanted| *wanted != current) {
        let heard = commit.heard();
        let converted = async {
            // The open converts the database, once the two are closed. The log stays
            storage::close(log, db).await?;
            storage::open(
                Rc::clone(&shard_ctx),
                shard_ctx.namespace(),
                Some(key_sorting),
            )
            .await
        };
        (log, db, commit) = match converted.await {
            Ok(converted) => converted,
            Err(error) => {
                let error = error.change_failed("database conversion failed");
                let recovered = storage::recover(Rc::clone(&shard_ctx), heard).await;
                let recovered = recovered.map(|files| ShardState::new(shard_ctx, files));
                return (recovered, Err(error));
            }
        };
        // The member still knows what its leaders told it
        commit.hear(heard);
    }
    let recorded = Term {
        number: term,
        config: TermConfig::of_new_term(config),
    };
    if let Err(error) = db.set_term(&recorded, storage::now_millis()).await {
        let error = ShardError::from(error).change_failed("persistent term failed");
        return (
            Some(ShardState::new(shard_ctx, (log, db, commit))),
            Err(error),
        );
    }
    let fenced = Fenced::new(shard_ctx, (log, db, commit));
    let head = fenced.head().await;
    let head = head.map_err(|error| error.change_failed("get head entry failed"));
    (Some(fenced.into()), head)
}

/// Drops the entries of `log`, of the shard of `shard_ctx`, after `head_offset`, the last one that it has
/// in common with the leader. Returns the offset of the last one left.
///
/// # Errors
///
/// - [`ShardError::TruncateBelowCommitOffset`]: that drops entries that the database
///   applied.
/// - [`ShardError::ChangeFailed`]: the log failed, or refused to drop an entry that a
///   majority committed.
pub(crate) async fn truncate<F: Fs, R>(
    log: &mut Log,
    shard_ctx: &ShardContext<F, R>,
    head_offset: i64,
) -> Result<i64, ShardError> {
    let commit_offset = log.reader().applied_offset();
    if head_offset < commit_offset {
        return Err(ShardError::TruncateBelowCommitOffset {
            offset: head_offset,
            commit_offset,
        });
    }
    let last_offset = log.reader().last_offset();
    if last_offset == INVALID_OFFSET {
        return Ok(INVALID_OFFSET);
    }
    let truncated = log.truncate(head_offset).await;
    if let Err(fanwal::Error::BelowCommit { commit }) = &truncated {
        tracing::error!(
            namespace = shard_ctx.namespace(),
            shard = shard_ctx.id,
            head_offset,
            commit,
            "Bug: the leader truncates entries that a quorum committed"
        );
    }
    truncated.map_err(|error| {
        ShardError::from(error).change_failed(format!(
            "failed to truncate wal. truncate-offset: {head_offset} - wal-last-offset: {last_offset}"
        ))
    })?;
    Ok(log.reader().last_offset())
}

/// Checks that the shard, which is in `role`, can take `term`, with `config`, before anything of it
/// changes.
///
/// # Errors
///
/// - [`ShardError::TermInvalid`]: the term is before the shard's.
/// - [`ShardError::TermFeaturesUnsupported`]: it pins features that this binary doesn't
///   support.
pub(crate) fn check_new_term<F: Fs + 'static, R: ReplicationProvider + 'static>(
    role: &impl ShardRole<F, R>,
    term: i64,
    config: Option<&NewTermConfig>,
) -> Result<(), ShardError> {
    let (shard_ctx, current) = (role.shard_ctx(), role.term());
    if term < current {
        tracing::warn!(
            namespace = shard_ctx.namespace(),
            shard = shard_ctx.id,
            current_term = current,
            new_term = term,
            "Failed to fence with invalid term"
        );
        return Err(ShardError::TermInvalid { term, current });
    }
    let pinned = config.into_iter().flat_map(|config| &config.features);
    let features = feature::unsupported(pinned.copied());
    if features.is_empty() {
        return Ok(());
    }
    tracing::error!(
        namespace = shard_ctx.namespace(),
        shard = shard_ctx.id,
        new_term = term,
        unsupported = ?features,
        "Rejecting new term: it pins features not supported by this binary"
    );
    Err(ShardError::TermFeaturesUnsupported { term, features })
}
