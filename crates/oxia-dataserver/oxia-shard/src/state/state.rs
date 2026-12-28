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
//! | `new_term` | `Fenced` | `Fenced` | `Fenced` | `Fenced`, not for its own term |
//! | `become_leader` | refused | `Leader` | `Leader` | refused |
//! | `truncate` | refused | `Follower` | `Follower`, but not once it has something of its leader | `Follower` |
//! | `replicate` | refused: a snapshot first | `Follower` | the next stream | `Follower` |
//! | `install_snapshot` | `Follower` | `Follower` | `Follower`, but not while a stream is open | `Follower` |
//! | `add_follower`, `remove_observer`, `freeze` | refused | refused | refused | the same `Leader` |
//! | `delete` | gone | gone | gone | gone |
//!
//! Each needs `t` to be the term of the shard, but for `new_term`, which takes a later one too, and for
//! `delete`, which takes any that isn't earlier. A stream or a snapshot may say none. Where there is
//! more than one reason to refuse a change, the order is Go's, as each function below has it. A change
//! that fails leaves the shard fenced, or without its files, for the next one to open.
//!
//! A state changes the shard itself: it stops, which gives it the [`Storage`], and whoever has that has the
//! shard [become](crate::Shard::become_fenced) the next state, also if the change fails. Until then the others
//! still see the one that has stopped, which tells its term and how far its log is.

use std::rc::Rc;
use std::time::{SystemTime, UNIX_EPOCH};

use enum_dispatch::enum_dispatch;
use oxia_db::{INVALID_TERM, feature};
use roble::Fs;

use crate::error::ShardError;
use crate::log::Log;
use crate::replication::ReplicationProvider;
use crate::state::fenced::Fenced;
use crate::state::follower::Follower;
use crate::state::leader::Leader;
use crate::state::notmember::NotMember;
use crate::state::storage::Storage;
use crate::{NewTermConfig, Shard, SplitRange};

/// A shard whose files are open, in the role that it has in its term. Each state takes the calls that change
/// the shard: those that it doesn't take, it refuses, and stays as it is.
#[enum_dispatch(ShardControl, ShardReplication)]
pub(crate) enum ShardState<F: Fs + 'static, R: ReplicationProvider + 'static> {
    NotMember(NotMember<F, R>),
    /// Its term has no leader yet, as far as this member knows.
    Fenced(Fenced<F, R>),
    /// It takes the entries of the leader of its term.
    Follower(Follower<F, R>),
    /// It leads its term. The calls of the clients have it too, and go on with it while the shard changes.
    Leader(Rc<Leader<F, R>>),
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardState<F, R> {
    /// The term, or [`INVALID_TERM`].
    pub(crate) fn term(&self) -> i64 {
        match self {
            ShardState::NotMember(_) => INVALID_TERM,
            ShardState::Fenced(state) => state.term,
            ShardState::Follower(state) => state.term,
            ShardState::Leader(state) => state.term,
        }
    }

    pub(crate) fn log(&self) -> &Log {
        match self {
            ShardState::NotMember(state) => &state.log,
            ShardState::Fenced(state) => &state.log,
            ShardState::Follower(state) => &state.log,
            ShardState::Leader(state) => &state.log,
        }
    }

    /// The range of the split child that the member observes the parent for, in this term.
    pub(crate) fn split(&self) -> Option<&SplitRange> {
        match self {
            ShardState::Follower(state) => state.split.as_ref(),
            _ => None,
        }
    }

    /// Ends the parts of the state, and gives the files out of it, which the next one goes on with. Whoever
    /// calls it has the shard become that one, whatever fails.
    ///
    /// Nothing works on them then, but the reads in progress of the clients, which have the only
    /// other handles on the database: what the state appended to the log is durable, or dropped,
    /// and its apply ended between two entries.
    ///
    /// # Errors
    ///
    /// [`ShardError::Closed`]: it has stopped already, and the change that stopped it panicked; or a part of
    /// it did. The shard takes no other change then.
    pub(crate) async fn stop(&self) -> Result<Storage<F>, ShardError> {
        match self {
            ShardState::NotMember(state) => state.stop(),
            ShardState::Fenced(state) => state.stop().await,
            ShardState::Follower(state) => state.stop().await,
            ShardState::Leader(state) => state.stop().await,
        }
    }
}

/// Checks that the shard, whose term is `current`, can take `term`, with `config`, before anything of it
/// changes. Without a term, it is the next one. Returns it.
///
/// # Errors
///
/// - [`ShardError::TermInvalid`]: the term is before the shard's.
/// - [`ShardError::TermFeaturesUnsupported`]: it pins features that this binary doesn't
///   support.
pub(crate) fn check_new_term<F: Fs + 'static, R: ReplicationProvider + 'static>(
    shard: &Shard<F, R>,
    current: i64,
    term: Option<i64>,
    config: Option<&NewTermConfig>,
) -> Result<i64, ShardError> {
    // After the last term, it is one that the shard refuses
    let term = term.unwrap_or(current.wrapping_add(1));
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
        return Ok(term);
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

/// Checks that `term`, of a call, is `current`, the one of the shard.
pub(super) fn check_term(term: i64, current: i64) -> Result<(), ShardError> {
    if term == current {
        Ok(())
    } else {
        Err(ShardError::TermInvalid { term, current })
    }
}

/// Checks that a stream or a snapshot of the leader of `term`, or of one that doesn't say it, is for the shard
/// of term `current`: one without a term takes any.
pub(super) fn check_stream_term(term: i64, current: i64) -> Result<(), ShardError> {
    if term == INVALID_TERM || current == INVALID_TERM {
        return Ok(());
    }
    check_term(term, current)
}

/// Checks that the shard, whose term is `current`, isn't deleted in an earlier one.
pub(super) fn check_delete<F: Fs + 'static, R: ReplicationProvider + 'static>(
    shard: &Shard<F, R>,
    current: i64,
    term: i64,
) -> Result<(), ShardError> {
    if term < current {
        tracing::warn!(
            namespace = shard.inner.namespace,
            shard = shard.inner.id,
            term = current,
            new_term = term,
            "Invalid term when deleting shard"
        );
        return Err(ShardError::TermInvalid { term, current });
    }
    Ok(())
}

/// Deletes the files of `storage`, of `shard`, whose state has stopped, and ends the shard.
pub(crate) async fn delete<F: Fs + 'static, R: ReplicationProvider + 'static>(
    shard: &Shard<F, R>,
    storage: Storage<F>,
) -> Result<(), ShardError> {
    tracing::info!(
        namespace = shard.inner.namespace,
        shard = shard.inner.id,
        "Deleting shard"
    );
    // They can take a while to go, and are no member any more: a coordinator that asks meanwhile, as
    // it adds this member again, would take them for the new one, caught up
    shard.become_closed();
    // The snapshots that load write nothing where the next shard of this id has its files
    shard.inner.loads.close().await;
    let deleted = storage.delete().await;
    deleted.map_err(|error| error.change_failed("delete shard failed"))?;
    shard.inner.tasks.ctx().cancel();
    Ok(())
}

/// The time that is written into the entries and the records, in milliseconds.
pub(crate) fn now_millis() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    now.map_or(0, |now| now.as_millis() as u64)
}
