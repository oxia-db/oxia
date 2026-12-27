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

//! A shard, in whatever role it has, and what each message does to it.

use std::rc::Rc;

use oxia_async::{CancellationToken, Promise};
use oxia_db::{Database, INVALID_TERM};
use roble::Fs;

use super::message::{Answer, ShardMessage};
use super::{Changed, ShardRole};
use crate::error::ShardError;
use crate::fenced::Fenced;
use crate::follower::Follower;
use crate::leader::Leader;
use crate::log::Log;
use crate::notmember::NotMember;
use crate::replica::Replica;
use crate::replication::{ReplicationProvider, Stream};
use crate::{FencedHead, Leadership, NewTermConfig, SplitRange};

/// A shard whose files are open, in the role that it has in its term.
pub(crate) enum ShardState<F: Fs + 'static, R: ReplicationProvider + 'static> {
    /// It has no term yet.
    NotMember(NotMember<F, R>),
    /// Its term has no leader yet, as far as this member knows.
    Fenced(Fenced<F, R>),
    /// It takes the entries of the leader of its term.
    Follower(Follower<F, R>),
    /// It leads its term.
    Leader(Leader<F, R>),
}

macro_rules! from_role {
    ($($role:ident),*) => {$(
        impl<F: Fs + 'static, R: ReplicationProvider + 'static> From<$role<F, R>> for ShardState<F, R> {
            fn from(role: $role<F, R>) -> Self {
                ShardState::$role(role)
            }
        }
    )*};
}

from_role!(NotMember, Fenced, Follower, Leader);

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardState<F, R> {
    /// The shard of `log` and `replica`, which has no role: fenced in the term that its database
    /// recorded, or no member of it without one.
    pub(crate) fn new(log: Log, replica: Replica<F, R>) -> Self {
        if replica.term().number == INVALID_TERM {
            NotMember::new(log, replica).into()
        } else {
            Fenced::new(log, replica).into()
        }
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardState<F, R> {
    /// Changes the shard as `message` says. What waits for another server does so in `ctx`, the
    /// context of the change.
    ///
    /// The large changes are in boxes of their own: a task has room for the largest, and moving it
    /// about would take most of a stack.
    pub(super) async fn change(
        self,
        ctx: &CancellationToken,
        message: ShardMessage,
    ) -> Ended<F, R> {
        let state = self;
        match message {
            ShardMessage::NewTerm {
                term,
                config,
                answer,
                ..
            } => {
                // After the last term, it is one that the shard refuses
                let next = || state.replica().term().number.wrapping_add(1);
                let term = term.unwrap_or_else(next);
                let fenced = Box::pin(state.new_term(term, config.as_ref())).await;
                Ended::new(fenced, answer)
            }
            ShardMessage::BecomeLeader {
                leadership,
                mut answer,
                ..
            } => {
                let mut led = Box::pin(state.become_leader(ctx, &leadership));
                let changed = tokio::select! {
                    biased;
                    changed = &mut led => changed,
                    // The others go on without their caller. Go's election ends with its call
                    () = answer.abandoned() => {
                        ctx.cancel();
                        led.await
                    }
                };
                Ended::new(changed, answer)
            }
            ShardMessage::Truncate {
                term,
                head_offset,
                answer,
                ..
            } => Ended::new(Box::pin(state.truncate(term, head_offset)).await, answer),
            ShardMessage::Replicate {
                term,
                split,
                stream,
                answer,
                ..
            } => Ended::new(Box::pin(state.replicate(term, split, stream)).await, answer),
            ShardMessage::InstallSnapshot {
                term,
                split,
                stream,
                answer,
                ..
            } => {
                let installed = Box::pin(state.install_snapshot(ctx, term, split, stream)).await;
                Ended::new(installed, answer)
            }
            ShardMessage::AddFollower {
                new_follower,
                answer,
            } => {
                let added = match leader_in(&state, new_follower.term) {
                    Ok(leader) => leader.add_follower(ctx, &new_follower).await,
                    Err(error) => Err(error),
                };
                Ended::new((Some(state), added), answer)
            }
            ShardMessage::RemoveObserver {
                term,
                follower,
                target_shard,
                answer,
            } => {
                let removed = match leader_in(&state, term) {
                    Ok(leader) => {
                        let quorum = leader.quorum();
                        quorum.remove_observer(&follower, target_shard).await
                    }
                    Err(error) => Err(error),
                };
                Ended::new((Some(state), removed), answer)
            }
            ShardMessage::Freeze {
                term,
                frozen,
                answer,
            } => {
                let head_offset = match leader_in(&state, term) {
                    Ok(leader) => leader.freeze(frozen).await,
                    Err(error) => Err(error),
                };
                Ended::new((Some(state), head_offset), answer)
            }
            ShardMessage::Delete {
                namespace,
                term,
                answer,
            } => Ended::new(Box::pin(delete(state, &namespace, term)).await, answer),
        }
    }
}

/// A change that ended.
pub(super) struct Ended<F: Fs + 'static, R: ReplicationProvider + 'static> {
    /// The shard in its next role, or none if its files are closed.
    pub(super) state: Option<Box<ShardState<F, R>>>,
    /// Gives the answer, once the actor has the shard back: whoever hears it finds the shard in
    /// its next role.
    pub(super) answer: Box<dyn FnOnce()>,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Ended<F, R> {
    fn new<T: 'static>((state, result): Changed<F, R, T>, answer: Answer<T>) -> Self {
        let state = state.map(Box::new);
        let answer = Box::new(move || answer.resolve(result));
        Ended { state, answer }
    }
}

/// The leader of the shard, which is in `state`, in `term`, for a call of the coordinator. A call
/// of an earlier term is told so whatever the role of the shard: it isn't to be tried again.
fn leader_in<F: Fs + 'static, R: ReplicationProvider + 'static>(
    state: &ShardState<F, R>,
    term: i64,
) -> Result<&Leader<F, R>, ShardError> {
    let replica = state.replica();
    if term < replica.term().number {
        replica.check_term(term)?;
    }
    let leader = state.leader()?;
    replica.check_term(term)?;
    Ok(leader)
}

/// Deletes the files of the shard, which is in `state`, unless `term` is before its own. The
/// shard then closes.
async fn delete<F: Fs + 'static, R: ReplicationProvider + 'static>(
    state: ShardState<F, R>,
    namespace: &str,
    term: i64,
) -> Changed<F, R, ()> {
    let env = Rc::clone(state.replica().env());
    let current = state.replica().term().number;
    if term < current {
        tracing::warn!(
            namespace,
            shard = env.shard,
            term = current,
            new_term = term,
            "Invalid term when deleting shard"
        );
        return (Some(state), Err(ShardError::InvalidTerm { term, current }));
    }
    tracing::info!(
        namespace,
        shard = env.shard,
        term = current,
        "Deleting shard"
    );
    let (log, replica) = state.stop().await;
    // They can take a while to go, and are no member any more: a coordinator that asks meanwhile, as
    // it adds this member again, would take them for the new one, caught up
    env.published.close();
    let deleted = async {
        // The log goes first, once the readers of the database have ended, and the database even if
        // the log doesn't
        let db = replica.into_db().await;
        let log = log.delete().await;
        db.delete().await?;
        log
    };
    let deleted = deleted.await;
    if deleted.is_ok() {
        env.ctx.cancel();
    }
    let deleted = deleted.map_err(|error| error.unavailable("delete shard failed"));
    (None, deleted)
}

macro_rules! in_role {
    ($state:expr, $role:ident => $call:expr) => {
        match $state {
            ShardState::NotMember($role) => $call,
            ShardState::Fenced($role) => $call,
            ShardState::Follower($role) => $call,
            ShardState::Leader($role) => $call,
        }
    };
}

/// Passes each call to the role.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardRole<F, R> for ShardState<F, R> {
    fn replica(&self) -> &Replica<F, R> {
        in_role!(self, role => role.replica())
    }

    async fn stop(self) -> (Log, Replica<F, R>) {
        in_role!(self, role => role.stop().await)
    }

    fn leader(&self) -> Result<&Leader<F, R>, ShardError> {
        in_role!(self, role => role.leader())
    }

    async fn new_term(
        self,
        term: i64,
        config: Option<&NewTermConfig>,
    ) -> Changed<F, R, FencedHead> {
        in_role!(self, role => role.new_term(term, config).await)
    }

    async fn become_leader(
        self,
        ctx: &CancellationToken,
        leadership: &Leadership,
    ) -> Changed<F, R, ()> {
        in_role!(self, role => role.become_leader(ctx, leadership).await)
    }

    async fn truncate(self, term: i64, head_offset: i64) -> Changed<F, R, i64> {
        in_role!(self, role => role.truncate(term, head_offset).await)
    }

    async fn replicate(
        self,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Changed<F, R, Promise<Result<(), ShardError>>> {
        in_role!(self, role => role.replicate(term, split, stream).await)
    }

    async fn install_snapshot(
        self,
        ctx: &CancellationToken,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Changed<F, R, ()> {
        in_role!(self, role => role.install_snapshot(ctx, term, split, stream).await)
    }
}
