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

use std::cell::Cell;

use buffa::EnumValue;
use oxia_async::{CancellationToken, Promise};
use oxia_ds_db::INVALID_TERM;
use oxia_ds_db::{Database, DatabaseReader, INVALID_OFFSET, Term, TermConfig};
use oxia_proto::replication::{EntryId, Feature};
use oxia_stream::{Replies, Requests};
use roble::Fs;

use crate::error::ShardError;
use crate::log::Log;
use crate::replication::ReplicationProvider;
use crate::state::apply_committed::{ApplyWorker, Applying};
use crate::state::follower::{Follower, follow};
use crate::state::leader::become_leader;
use crate::state::storage::Storage;
use crate::state::{CommitOffset, now_millis};
use crate::traits::ShardLifecycle;
use crate::{
    Leadership, NewTermConfig, Role, Shard, ShardControl, ShardReplication, ShardStatus, SplitRange,
};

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
pub(crate) struct Fenced<F: Fs + 'static, R: ReplicationProvider + 'static> {
    shard: Shard<F, R>,
    term: i64,
    log: Log,
    /// What applies the entries, and what is committed. None once it has closed.
    running: Cell<Option<(ApplyWorker<F>, CommitOffset)>>,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Fenced<F, R> {
    /// The shard of `storage`, whose state has closed, or that just opened.
    pub(crate) fn new(shard: &Shard<F, R>, storage: Storage<F>) -> Self {
        let Storage { log, db, commit } = storage;
        let term = db.reader().term().number;
        let ctx = shard.inner.tasks.ctx().child_token();
        let applying = Applying::new(shard, term, &log, commit.committed());
        let worker = ApplyWorker::new(ctx, applying, db);
        Fenced {
            shard: shard.clone(),
            term,
            log,
            running: Cell::new(Some((worker, commit))),
        }
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardLifecycle<F> for Fenced<F, R> {
    fn term(&self) -> i64 {
        self.term
    }

    fn log(&self) -> &Log {
        &self.log
    }

    async fn close(&self) -> Result<Storage<F>, ShardError> {
        let (worker, commit) = self.running.take().ok_or(ShardError::Closed)?;
        let db = worker.close().await?;
        let log = self.log.clone();
        Ok(Storage { log, db, commit })
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardControl for Fenced<F, R> {
    fn role(&self) -> Role {
        Role::Fenced
    }

    async fn new_term(
        &self,
        term: Option<i64>,
        config: Option<NewTermConfig>,
    ) -> Result<FencedHead, ShardError> {
        fence(&self.shard, self.close().await?, term, config.as_ref()).await
    }

    async fn become_leader(
        &self,
        ctx: &CancellationToken,
        leadership: Leadership,
    ) -> Result<(), ShardError> {
        if leadership.term != self.term {
            return Err(ShardError::TermInvalid {
                term: leadership.term,
                current: self.term,
            });
        }
        become_leader(ctx, &self.shard, self.close().await?, &leadership).await
    }

    async fn get_status(&self) -> Result<ShardStatus, ShardError> {
        Ok(ShardStatus::of_member(self.role(), self.term, &self.log))
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardReplication for Fenced<F, R> {
    /// It then follows the leader that asked.
    async fn truncate(&self, term: i64, head_offset: i64) -> Result<i64, ShardError> {
        if term != self.term {
            return Err(ShardError::TermInvalid {
                term,
                current: self.term,
            });
        }
        truncate(&self.shard, self.close().await?, None, head_offset).await
    }

    /// The first entry of the stream makes it a follower for the others.
    async fn append_entries(
        &self,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<Promise<Result<(), ShardError>>, ShardError> {
        if term != INVALID_TERM && term != self.term {
            return Err(ShardError::TermInvalid {
                term,
                current: self.term,
            });
        }
        let storage = self.close().await?;
        Ok(follow(
            &self.shard,
            storage,
            split,
            false,
            (requests, replies),
        ))
    }
}

/// Where the log of `storage` ends, for the election, and what is known to be committed: the leader of the term
/// doesn't truncate `shard` below it.
async fn head<F: Fs + 'static, R: ReplicationProvider + 'static>(
    shard: &Shard<F, R>,
    storage: &Storage<F>,
) -> Result<FencedHead, ShardError> {
    let Storage { log, db, commit } = storage;
    let term = db.reader().term().number;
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

/// Fences the shard of `storage`, whose state has closed, in `term`, with `config`. The call of the [`Shard`]
/// checked both, and has numbered the term if its caller didn't, so there always is one.
///
/// The database takes the key sorting of the term: one that a stream of the leader
/// opened, before the first term, sorts its keys hierarchically. If it can't, it stays
/// as it was, for the next new term to convert.
pub(crate) async fn fence<F: Fs + 'static, R: ReplicationProvider + 'static>(
    shard: &Shard<F, R>,
    mut storage: Storage<F>,
    term: Option<i64>,
    config: Option<&NewTermConfig>,
) -> Result<FencedHead, ShardError> {
    let current = storage.db.reader().key_sorting();
    let key_sorting = config.and_then(|config| config.key_sorting);
    if let Some(key_sorting) = key_sorting.filter(|wanted| *wanted != current) {
        let heard = storage.commit.heard();
        let converted = async {
            // The open converts the database, once the two are closed. The log stays
            storage.close().await?;
            Storage::open(shard, Some(key_sorting)).await
        };
        storage = match converted.await {
            Ok(converted) => converted,
            Err(error) => {
                shard.recover(heard).await;
                return Err(error.change_failed("database conversion failed"));
            }
        };
        // The member still knows what its leaders told it
        storage.commit.hear(heard);
    }
    let recorded = Term {
        number: term.expect("the shard numbers the term"),
        config: TermConfig::of_new_term(config),
    };
    if let Err(error) = storage.db.set_term(&recorded, now_millis()).await {
        shard.become_fenced(storage);
        return Err(ShardError::from(error).change_failed("persistent term failed"));
    }
    let head = head(shard, &storage).await;
    shard.become_fenced(storage);
    head.map_err(|error| error.change_failed("get head entry failed"))
}

/// Truncates the log of `storage`, of `shard`, whose state has closed, as the leader of its term asks, and
/// has the shard follow that leader, in the range of `split`. If that fails, the others see it fenced.
pub(crate) async fn truncate<F: Fs + 'static, R: ReplicationProvider + 'static>(
    shard: &Shard<F, R>,
    storage: Storage<F>,
    split: Option<SplitRange>,
    head_offset: i64,
) -> Result<i64, ShardError> {
    let truncated = truncate_log(&storage.log, shard, head_offset).await;
    shard.become_follower(Follower::new(
        shard,
        storage,
        split,
        truncated.is_ok(),
        None,
    ));
    truncated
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
async fn truncate_log<F: Fs + 'static, R: ReplicationProvider + 'static>(
    log: &Log,
    shard: &Shard<F, R>,
    head_offset: i64,
) -> Result<i64, ShardError> {
    let commit_offset = log.applied_offset();
    if head_offset < commit_offset {
        return Err(ShardError::TruncateBelowCommitOffset {
            offset: head_offset,
            commit_offset,
        });
    }
    let last_offset = log.last_offset();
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
    Ok(log.last_offset())
}
