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

//! The state of a shard, and what each change does to it.
//!
//! | Call of term `t` | `NotMember` | `Fenced` | `Follower` | `Leader` |
//! |---|---|---|---|---|
//! | `new_term` ([`check_new_term`], [`fence`]) | `Fenced` | `Fenced` | `Fenced` | `Fenced`, not for its own term |
//! | `become_leader` ([`become_leader`](crate::state::leader::become_leader)) | refused | `Leader` | `Leader` | refused |
//! | `truncate` ([`truncate`]) | refused | `Follower`, or `Fenced` if the leader may lack its last entry | the same, but not once it has something of its leader | as `Fenced` |
//! | `append_entries` ([`follow`]) | refused: a snapshot first | `Follower` | the next stream | `Follower` |
//! | `install_snapshot` ([`swap`](crate::state::follower::snapshot::swap)) | `Follower` | `Follower` | `Follower`, but not while a stream is open | refused once whole |
//! | `add_follower`, `remove_observer`, `freeze` | refused | refused | refused | the same `Leader` |
//! | `delete` | gone: a `NotMember` without files | gone | gone | gone |
//!
//! Each needs `t` to be the term of the shard, but for `new_term`, which takes a later one too, and for
//! `delete`, which takes any that isn't earlier. Where there is more than one reason to refuse a change, the order
//! is Go's. A change that fails leaves the shard fenced, or without its files, for the next one to open.
//!
//! What several states do for a change is in the functions below, once. The deletion is the
//! [shard's](crate::Shard), which opened the files.
//!
//! A state doesn't have the shard, only its [context](crate::shard::ShardContext). For a change, it closes, which gives
//! it the [`Storage`](crate::shard::Storage), and returns the next state, made of that, also if the change
//! [fails](Changed). The shard [goes on](crate::Shard::change_state) with it. Until then the others still see the
//! one that has closed, which tells its term and how far its log is.

use std::ops::Deref;
use std::rc::Rc;

use buffa::EnumValue;
use enum_dispatch::enum_dispatch;
use oxia_async::Promise;
use oxia_ds_db::{
    Database, DatabaseReader, INVALID_OFFSET, INVALID_TERM, NewTermConfig, SplitRange, Term,
    TermConfig, feature,
};
use oxia_proto::replication::EntryId;
use oxia_stream::{Replies, Requests};
use roble::Fs;

use crate::FencedHead;
use crate::error::ShardError;
use crate::log::Log;
use crate::shard::{ShardContext, Storage};
use crate::state::fenced::Fenced;
use crate::state::follower::{Follower, LeaderStream};
use crate::state::leader::Leader;
use crate::state::leader::quorum::highest_entry_of_term;
use crate::state::notmember::NotMember;
use crate::transport::ReplicationProvider;

/// The state of a shard: a handle, whose clones are the same state, as those of a [`Shard`](crate::Shard) are the
/// same shard. Whoever has a clone goes on with that state while the shard goes to the next one.
pub(crate) struct ShardState<F: Fs + 'static, R: ReplicationProvider + 'static> {
    inner: Rc<ShardStateInner<F, R>>,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardState<F, R> {
    pub(crate) fn new(inner: ShardStateInner<F, R>) -> Self {
        let inner = Rc::new(inner);
        ShardState { inner }
    }

    /// Whether the shard hasn't changed between the two: another state of the same role and term isn't this one.
    pub(crate) fn is_same(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.inner, &other.inner)
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Clone for ShardState<F, R> {
    fn clone(&self) -> Self {
        let inner = Rc::clone(&self.inner);
        ShardState { inner }
    }
}

/// The calls of the state are those of the role that it is.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> Deref for ShardState<F, R> {
    type Target = ShardStateInner<F, R>;

    fn deref(&self) -> &ShardStateInner<F, R> {
        &self.inner
    }
}

/// A shard in the role that it has in its term, or without one, as it starts. Each state takes the calls that change
/// the shard: those that it doesn't take, it refuses, and stays as it is.
#[enum_dispatch(
    ShardRole,
    ShardWriter,
    ShardReader<F>,
    ShardSession,
    ShardLifecycle<F, R>
)]
pub(crate) enum ShardStateInner<F: Fs + 'static, R: ReplicationProvider + 'static> {
    /// It has no term, or its files aren't open: a change opens them before it calls the state.
    NotMember(NotMember<F, R>),
    /// Its term has no leader yet, as far as this member knows.
    Fenced(Fenced<F, R>),
    /// It takes the entries of the leader of its term.
    Follower(Follower<F, R>),
    /// It leads its term. The calls of the clients have it too, and go on with it while the shard changes.
    Leader(Leader<F, R>),
}

/// What a change comes to once the state has closed: the next one, also if the change failed, for the shard to
/// [go on](crate::Shard::change_state) with at once, and the answer to the call. A change that is refused before
/// that has an error in its place, and the state stays. So does one whose [close](crate::ShardLifecycle::close) fails:
/// it has closed then, and takes no other change.
pub(crate) type Changed<F, R, T> = (ShardStateInner<F, R>, Result<T, ShardError>);

/// Checks that a call is of the term of the shard, `current`.
pub(crate) fn check_term(term: i64, current: i64) -> Result<(), ShardError> {
    if term == current {
        Ok(())
    } else {
        Err(ShardError::TermInvalid { term, current })
    }
}

/// Checks that `shard`, of the term `current`, can be fenced in `term`, with `config`, before its state closes.
/// Returns the number of the term, which is the next one if the call has none.
///
/// # Errors
///
/// - [`ShardError::TermInvalid`]: the term is before the shard's.
/// - [`ShardError::TermFeaturesUnsupported`]: it pins features that this binary doesn't support.
pub(crate) fn check_new_term<F: Fs + 'static, R: ReplicationProvider + 'static>(
    shard: &ShardContext<F, R>,
    current: i64,
    term: Option<i64>,
    config: Option<&NewTermConfig>,
) -> Result<i64, ShardError> {
    let (namespace, id) = (&shard.namespace, shard.id);
    // After the last term, it is one that the shard refuses
    let term = term.unwrap_or(current.wrapping_add(1));
    if term < current {
        tracing::warn!(
            namespace,
            shard = id,
            current_term = current,
            new_term = term,
            "Failed to fence with invalid term"
        );
        return Err(ShardError::TermInvalid { term, current });
    }
    let pinned = config.iter().flat_map(|config| &config.features);
    let features = feature::unsupported(pinned.copied());
    if !features.is_empty() {
        tracing::error!(
            namespace,
            shard = id,
            new_term = term,
            unsupported = ?features,
            "Rejecting new term: it pins features not supported by this binary"
        );
        return Err(ShardError::TermFeaturesUnsupported { term, features });
    }
    Ok(term)
}

/// Fences the shard of `storage`, whose state has closed, in `term`, with `config`, which are
/// [checked](check_new_term). It answers where its log ends, for the election, and what is known to be committed: the
/// leader of the term doesn't truncate it below that.
///
/// The database takes the key sorting of the term: one that a stream of the leader
/// opened, before the first term, sorts its keys hierarchically. If it can't, it stays
/// as it was, for the next new term to convert.
///
/// The member had [`followed`](crate::ShardLifecycle::followed) the leader of a term.
pub(crate) async fn fence<F: Fs + 'static, R: ReplicationProvider + 'static>(
    shard: &Rc<ShardContext<F, R>>,
    mut storage: Storage<F>,
    term: i64,
    config: Option<&NewTermConfig>,
    followed: Option<i64>,
) -> Changed<F, R, FencedHead> {
    let current = storage.db.reader().key_sorting();
    let key_sorting = config.and_then(|config| config.key_sorting);
    if let Some(key_sorting) = key_sorting.filter(|wanted| *wanted != current) {
        let heard = storage.commit.heard();
        let converted = async {
            // The open converts the database, once the two are closed. The log stays
            storage.close().await?;
            shard.open_storage(Some(key_sorting)).await
        };
        storage = match converted.await {
            Ok(converted) => converted,
            Err(error) => {
                let next = shard.recover(heard, followed).await;
                return (next, Err(error.change_failed("database conversion failed")));
            }
        };
        // The member still knows what its leaders told it
        storage.commit.hear(heard);
    }
    let recorded = Term {
        number: term,
        config: TermConfig::of_new_term(config),
    };
    if let Err(error) = storage.db.set_term(&recorded, oxia_rt::now_millis()).await {
        let error = ShardError::from(error).change_failed("persistent term failed");
        return (shard.fenced(storage, followed), Err(error));
    }
    let head_entry_id = match end_of(&storage.log).await {
        Ok(last) => last,
        Err(error) => {
            let error = error.change_failed("get head entry failed");
            return (shard.fenced(storage, followed), Err(error));
        }
    };
    let commit = &storage.commit;
    let commit_offset = commit.committed().get().max(commit.heard());
    tracing::info!(
        namespace = shard.namespace,
        shard = shard.id,
        term,
        head_term = head_entry_id.term,
        head_offset = head_entry_id.offset,
        commit_offset,
        "Shard successfully initialized in new term"
    );
    let features = storage.db.reader().features();
    let head = FencedHead {
        term,
        head_entry_id,
        features_enabled: features.iter().map(EnumValue::from).collect(),
        commit_offset,
    };
    (shard.fenced(storage, followed), Ok(head))
}

/// Where `log` ends: its last entry, or, without one, as after a snapshot, where the database does, at an entry of no
/// term.
///
/// # Errors
///
/// Those of [`Log::entry_id`].
async fn end_of(log: &Log) -> Result<EntryId, ShardError> {
    let mut last = log.last_entry_id().await?;
    if last.offset == INVALID_OFFSET {
        last.offset = log.applied_offset();
    }
    Ok(last)
}

/// Drops the entries of the log of `storage`, of `shard`, whose state has closed, after the offset of `head`, and
/// those of a later term than `head`, if that has one: the leader of its term has none of them. It answers
/// [where the log then ends](end_of). The shard follows that leader, in the range of `split`, if it
/// [has](leader_has) that entry. Otherwise, and if it fails, the others see the shard fenced, and the leader can
/// ask again.
///
/// # Errors
///
/// - [`ShardError::TruncateBelowCommitOffset`]: that drops entries that the database
///   applied.
/// - [`ShardError::ChangeFailed`]: the log failed, ends before `head`, or refused to drop an entry that
///   a majority committed.
/// - Those of [`Log::entry_id`].
pub(crate) async fn truncate<F: Fs + 'static, R: ReplicationProvider + 'static>(
    shard: &Rc<ShardContext<F, R>>,
    storage: Storage<F>,
    split: Option<SplitRange>,
    head: &EntryId,
) -> Changed<F, R, EntryId> {
    let log = &storage.log;
    let truncated = async {
        let (commit_offset, last_offset) = (log.applied_offset(), log.last_offset());
        let mut head_offset = head.offset;
        if head.term != INVALID_TERM && head_offset <= last_offset {
            let highest = highest_entry_of_term(log, head.term).await?;
            // The one before the log, if all of it is of later terms
            let before_log = log.start_offset() - 1;
            head_offset = head_offset.min(highest.offset.max(before_log));
        }
        if head_offset < commit_offset {
            return Err(ShardError::TruncateBelowCommitOffset {
                offset: head_offset,
                commit_offset,
            });
        }
        if last_offset == INVALID_OFFSET {
            return end_of(log).await;
        }
        let truncated = log.truncate(head_offset).await;
        if let Err(fanwal::Error::BelowCommit { commit }) = &truncated {
            tracing::error!(
                namespace = shard.namespace,
                shard = shard.id,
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
        end_of(log).await
    };
    let truncated = truncated.await;
    let follows = truncated.as_ref().is_ok_and(|last| leader_has(head, last));
    let follower = Follower::new(shard, storage, split, follows, None);
    (follower.into(), truncated)
}

/// Whether a member that truncated its log to `head` knows that the leader has `last`, the last entry left. It does
/// if both are of one term: a log that has an entry has those of its term before it. It also does if none is left, or
/// if `head` has no term: the leader then goes by the offset alone.
fn leader_has(head: &EntryId, last: &EntryId) -> bool {
    head.term == INVALID_TERM || last.term == INVALID_TERM || last.term == head.term
}

/// Has the shard of `storage`, whose state has closed, follow the leader of `stream`, whose entries it takes,
/// and keep only what is in the range of `split`, if any, of what it applies. The others see it follow at once
/// if it `follows` already. The promise is kept once the stream ends, with how it does, for the leader.
pub(crate) fn follow<F: Fs + 'static, R: ReplicationProvider + 'static>(
    shard: &Rc<ShardContext<F, R>>,
    storage: Storage<F>,
    split: Option<SplitRange>,
    follows: bool,
    stream: (Requests, Replies),
) -> Changed<F, R, Promise<Result<(), ShardError>>> {
    let (stream, ended) = LeaderStream::new(stream);
    let follower = Follower::new(shard, storage, split, follows, Some(stream));
    (follower.into(), Ok(ended))
}
