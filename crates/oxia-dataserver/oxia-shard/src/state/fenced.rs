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

use buffa::EnumValue;
use oxia_async::{CancellationToken, Promise};
use oxia_db::{Database, DatabaseReader, DbReader, INVALID_OFFSET, Term, TermConfig, feature};
use oxia_proto::replication::{EntryId, Feature};
use roble::Fs;

use crate::error::ShardError;
use crate::log::{Log, LogReader};
use crate::replication::ReplicationProvider;
use crate::shard::CurrentState;
use crate::state::apply_committed::{ApplyWorker, Applying};
use crate::state::follower::Follower;
use crate::state::leader::become_leader;
use crate::state::state::{check_stream_term, check_term};
use crate::state::{CommitOffset, OpenFiles, Outcome, ShardState, State, Stream, now_millis};
use crate::{Leadership, NewTermConfig, Role, Shard, SplitRange};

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
pub(crate) struct Fenced<F: Fs> {
    log: Log,
    commit: CommitOffset,
    pub(super) worker: ApplyWorker<F>,
}

impl<F: Fs + 'static> Fenced<F> {
    /// The shard of `files`, whose state ended, or that just opened.
    pub(crate) fn new<R: ReplicationProvider + 'static>(
        shard: &Shard<F, R>,
        files: OpenFiles<F>,
    ) -> Self {
        let (log, db, commit) = files;
        let term = db.reader().term().number;
        let ctx = shard.inner.tasks.ctx().child_token();
        let applying = Applying::new(shard, term, log.reader(), commit.committed());
        let worker = ApplyWorker::new(ctx, applying, db);
        Fenced {
            log,
            commit,
            worker,
        }
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> State<F, R> for Fenced<F> {
    fn role(&self) -> Role {
        Role::Fenced
    }

    fn reader(&self) -> &DbReader<F> {
        &self.worker.reader
    }

    fn log(&self) -> &LogReader {
        self.log.reader()
    }

    async fn stop(self) -> OpenFiles<F> {
        (self.log, self.worker.stop().await, self.commit)
    }

    async fn become_leader(
        self,
        shard: &Shard<F, R>,
        ctx: &CancellationToken,
        leadership: &Leadership,
    ) -> Outcome<F, R, ()> {
        become_leader(ctx, shard, self.into(), leadership).await
    }

    /// It then follows the leader that asked. It is fenced again if it fails.
    async fn truncate(
        self,
        shard: &Shard<F, R>,
        term: i64,
        head_offset: i64,
    ) -> Outcome<F, R, i64> {
        if let Err(error) = check_term(term, self.worker.reader.term().number) {
            return self.refuse(error);
        }
        let mut files = State::<F, R>::stop(self).await;
        let truncated = truncate(&mut files.0, shard, head_offset).await;
        if truncated.is_err() {
            return (CurrentState::Open(ShardState::new(shard, files)), truncated);
        }
        let follower = Follower::new(shard, files, None, true);
        (CurrentState::Open(follower.into()), truncated)
    }

    /// The first entry of the stream makes it a follower for the others.
    async fn replicate(
        self,
        shard: &Shard<F, R>,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Outcome<F, R, Promise<Result<(), ShardError>>> {
        if let Err(error) = check_stream_term(term, self.worker.reader.term().number) {
            return self.refuse(error);
        }
        let files = State::<F, R>::stop(self).await;
        let follower = Follower::new(shard, files, split, false);
        let (follower, ended) = follower.follow(shard, stream).await;
        (CurrentState::Open(follower.into()), Ok(ended))
    }
}

/// Where the log of `files` ends, for the election, and what is known to be committed: the leader of the term
/// doesn't truncate `shard` below it.
async fn head<F: Fs + 'static, R: ReplicationProvider + 'static>(
    shard: &Shard<F, R>,
    (log, db, commit): &OpenFiles<F>,
) -> Result<FencedHead, ShardError> {
    let (log, term) = (log.reader(), db.reader().term().number);
    let mut head_entry_id = log.last_entry_id().await?;
    if head_entry_id.offset == INVALID_OFFSET {
        // A log without an entry, as after a snapshot, ends where the database does, at an
        // entry of no term
        head_entry_id.offset = log.applied_offset();
    }
    let commit_offset = commit.committed().get().max(commit.heard());
    tracing::info!(
        namespace = shard.inner.namespace,
        shard = shard.inner.id,
        term,
        head_term = head_entry_id.term,
        head_offset = head_entry_id.offset,
        commit_offset,
        "Shard successfully initialized in new term"
    );
    let features = db.reader().features();
    Ok(FencedHead {
        term,
        head_entry_id,
        features_enabled: features.iter().map(EnumValue::from).collect(),
        commit_offset,
    })
}

/// Fences the shard of `files`, whose state ended, in `term`, with `config`, once they
/// are [checked](check_new_term).
///
/// The database takes the key sorting of the term: one that a stream of the leader
/// opened, before the first term, sorts its keys hierarchically. If it can't, it stays
/// as it was, for the next new term to convert.
pub(crate) async fn fence<F: Fs + 'static, R: ReplicationProvider + 'static>(
    shard: &Shard<F, R>,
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
            let log = log.close().await;
            db.close().await?;
            log?;
            shard.open_files(Some(key_sorting)).await
        };
        (log, db, commit) = match converted.await {
            Ok(converted) => converted,
            Err(error) => {
                let error = error.change_failed("database conversion failed");
                return (ShardState::recover(shard, heard).await, Err(error));
            }
        };
        // The member still knows what its leaders told it
        commit.hear(heard);
    }
    let recorded = Term {
        number: term,
        config: TermConfig::of_new_term(config),
    };
    if let Err(error) = db.set_term(&recorded, now_millis()).await {
        let error = ShardError::from(error).change_failed("persistent term failed");
        return (
            CurrentState::Open(ShardState::new(shard, (log, db, commit))),
            Err(error),
        );
    }
    let files = (log, db, commit);
    let head = head(shard, &files).await;
    let head = head.map_err(|error| error.change_failed("get head entry failed"));
    (CurrentState::Open(Fenced::new(shard, files).into()), head)
}

/// Drops the entries of `log`, of `shard`, after `head_offset`, the last one that it has
/// in common with the leader. Returns the offset of the last one left.
///
/// # Errors
///
/// - [`ShardError::TruncateBelowCommitOffset`]: that drops entries that the database
///   applied.
/// - [`ShardError::ChangeFailed`]: the log failed, or refused to drop an entry that a
///   majority committed.
pub(crate) async fn truncate<F: Fs + 'static, R: ReplicationProvider + 'static>(
    log: &mut Log,
    shard: &Shard<F, R>,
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
            namespace = shard.inner.namespace,
            shard = shard.inner.id,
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

/// Checks that the shard, whose term is `current`, can take `term`, with `config`, before anything of it
/// changes.
///
/// # Errors
///
/// - [`ShardError::TermInvalid`]: the term is before the shard's.
/// - [`ShardError::TermFeaturesUnsupported`]: it pins features that this binary doesn't
///   support.
pub(crate) fn check_new_term<F: Fs + 'static, R: ReplicationProvider + 'static>(
    shard: &Shard<F, R>,
    current: i64,
    term: i64,
    config: Option<&NewTermConfig>,
) -> Result<(), ShardError> {
    if term < current {
        tracing::warn!(
            namespace = shard.inner.namespace,
            shard = shard.inner.id,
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
        namespace = shard.inner.namespace,
        shard = shard.inner.id,
        new_term = term,
        unsupported = ?features,
        "Rejecting new term: it pins features not supported by this binary"
    );
    Err(ShardError::TermFeaturesUnsupported { term, features })
}
