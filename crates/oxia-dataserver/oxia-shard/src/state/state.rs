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

//! A shard, in whatever role it has, and what each change does to it.

use std::rc::Rc;

use oxia_async::{CancellationToken, Promise};
use oxia_db::{Database, DatabaseReader, DbReader, INVALID_TERM};
use roble::Fs;

use crate::change::Stream;
use crate::change::{Answer, ShardChange};
use crate::context::ShardContext;
use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::state::fenced::Fenced;
use crate::state::follower::Follower;
use crate::state::leader::Leader;
use crate::state::notmember::NotMember;
use crate::storage::OpenFiles;
use crate::{FencedHead, Leadership, NewTermConfig, Role, SplitRange};

/// What a change of a shard gives back: the shard in its next role, or as it was if it
/// refused the change, or none if its files are closed; and the answer to the call.
pub(crate) type Outcome<F, R, T> = (Option<ShardState<F, R>>, Result<T, ShardError>);

/// What a shard does in a role. A change consumes the role, and gives the next one.
///
/// One that waits for another server does so in its own context, `ctx`: cancelled, it waits no
/// longer. The role that it starts lives in the context of the shard, and outlasts it.
pub(crate) trait ShardRole<F: Fs + 'static, R: ReplicationProvider + 'static>:
    Sized + Into<ShardState<F, R>>
{
    fn shard_ctx(&self) -> &Rc<ShardContext<F, R>>;

    /// The database, for everyone who reads it.
    fn reader(&self) -> &DbReader<F>;

    /// The term, which the database recorded, or [`INVALID_TERM`].
    fn term(&self) -> i64 {
        self.reader().term().number
    }

    /// Checks that `term`, of a call, is the one of the shard.
    fn check_term(&self, term: i64) -> Result<(), ShardError> {
        let current = self.term();
        if term != current {
            return Err(ShardError::TermInvalid { term, current });
        }
        Ok(())
    }

    /// The role, as the shard [shows](crate::context::View) it.
    fn role(&self) -> Role {
        self.shard_ctx().role()
    }

    /// Ends the parts of the role, and gives back the log and the database, which the next role goes on
    /// with.
    ///
    /// Nothing works on them then, but the reads in progress of the clients, which have the only
    /// other handles on the database: what the role appended to the log is durable, or dropped,
    /// and its apply ended between two entries. The next role goes on with nothing else of this
    /// one: its apply starts from the two alone.
    async fn stop(self) -> OpenFiles<F>;

    /// The leader, which alone serves the clients.
    ///
    /// # Errors
    ///
    /// [`ShardError::NotLeader`] in every other role.
    fn leader(&self) -> Result<&Leader<F, R>, ShardError> {
        Err(ShardError::NotLeader { role: self.role() })
    }

    /// Fences the shard in `term`, with `config`, if the call has one, and returns where its
    /// log ends, for the election.
    async fn new_term(self, term: i64, config: Option<&NewTermConfig>)
    -> Outcome<F, R, FencedHead>;

    /// Leads the shard in the term of `leadership`, once its followers agree.
    async fn become_leader(
        self,
        ctx: &CancellationToken,
        leadership: &Leadership,
    ) -> Outcome<F, R, ()>;

    /// Drops the entries of the log after `head_offset`, the last one in common with the
    /// leader of `term`, and returns the offset of the last one left.
    async fn truncate(self, term: i64, head_offset: i64) -> Outcome<F, R, i64>;

    /// Takes the entries of `stream`, of the leader of `term`, or of one that doesn't say
    /// it. The promise is kept once the stream ends.
    async fn replicate(
        self,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Outcome<F, R, oxia_async::Promise<Result<(), ShardError>>>;

    /// Replaces the log and the database with the snapshot of `stream`, of the leader of
    /// `term`, or of one that doesn't say it.
    async fn install_snapshot(
        self,
        ctx: &CancellationToken,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Outcome<F, R, ()>;
}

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
    /// The shard of `files`, which has no role: fenced in the term that its database
    /// recorded, or no member of it without one.
    pub(crate) fn new(shard_ctx: Rc<ShardContext<F, R>>, files: OpenFiles<F>) -> Self {
        let (_, db, _) = &files;
        if db.reader().term().number == INVALID_TERM {
            NotMember::new(shard_ctx, files).into()
        } else {
            Fenced::new(shard_ctx, files).into()
        }
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardState<F, R> {
    /// Makes `change`, and gives back what it ended with. What waits for another server does so in
    /// `ctx`, the context of the change.
    ///
    /// The large changes are in boxes of their own: a task has room for the largest, and moving it
    /// about would take most of a stack.
    pub(crate) async fn make_change(
        self,
        ctx: &CancellationToken,
        change: ShardChange,
    ) -> EndedChange<F, R> {
        let state = self;
        match change {
            ShardChange::NewTerm {
                term,
                config,
                answer,
                ..
            } => {
                // After the last term, it is one that the shard refuses
                let next = || state.term().wrapping_add(1);
                let term = term.unwrap_or_else(next);
                let fenced = Box::pin(state.new_term(term, config.as_ref())).await;
                EndedChange::new(fenced, answer)
            }
            ShardChange::BecomeLeader {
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
                EndedChange::new(changed, answer)
            }
            ShardChange::Truncate {
                term,
                head_offset,
                answer,
                ..
            } => EndedChange::new(Box::pin(state.truncate(term, head_offset)).await, answer),
            ShardChange::Replicate {
                term,
                split,
                stream,
                answer,
                ..
            } => EndedChange::new(Box::pin(state.replicate(term, split, stream)).await, answer),
            ShardChange::InstallSnapshot {
                term,
                split,
                stream,
                answer,
                ..
            } => {
                let installed = Box::pin(state.install_snapshot(ctx, term, split, stream)).await;
                EndedChange::new(installed, answer)
            }
            ShardChange::AddFollower {
                new_follower,
                answer,
            } => {
                let added = match leader_in(&state, new_follower.term) {
                    Ok(leader) => leader.add_follower(ctx, &new_follower).await,
                    Err(error) => Err(error),
                };
                EndedChange::new((Some(state), added), answer)
            }
            ShardChange::RemoveObserver {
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
                EndedChange::new((Some(state), removed), answer)
            }
            ShardChange::Freeze {
                term,
                frozen,
                answer,
            } => {
                let head_offset = match leader_in(&state, term) {
                    Ok(leader) => leader.freeze(frozen).await,
                    Err(error) => Err(error),
                };
                EndedChange::new((Some(state), head_offset), answer)
            }
            ShardChange::Delete {
                namespace,
                term,
                answer,
            } => {
                let deleted = Box::pin(delete(state, &namespace, term)).await;
                let is_deleted = deleted.1.is_ok();
                EndedChange {
                    is_deleted,
                    ..EndedChange::new(deleted, answer)
                }
            }
        }
    }
}

/// A change that ended.
pub(crate) struct EndedChange<F: Fs + 'static, R: ReplicationProvider + 'static> {
    /// The shard in its next role, or none if its files are closed.
    pub(crate) state: Option<Box<ShardState<F, R>>>,
    /// Whether the files of the shard are gone, so that the loop has to end it. Without them for
    /// another reason, as after a deletion that failed, the next change opens them again.
    pub(crate) is_deleted: bool,
    /// Gives the answer, once the loop has the shard back: whoever hears it finds the shard in
    /// its next role.
    pub(crate) answer: Box<dyn FnOnce()>,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> EndedChange<F, R> {
    fn new<T: 'static>((state, result): Outcome<F, R, T>, answer: Answer<T>) -> Self {
        let state = state.map(Box::new);
        let answer = Box::new(move || answer.resolve(result));
        EndedChange {
            state,
            is_deleted: false,
            answer,
        }
    }
}

/// The leader of the shard, which is in `state`, in `term`, for a call of the coordinator. A call
/// of an earlier term is told so whatever the role of the shard: it isn't to be tried again.
fn leader_in<F: Fs + 'static, R: ReplicationProvider + 'static>(
    state: &ShardState<F, R>,
    term: i64,
) -> Result<&Leader<F, R>, ShardError> {
    if term < state.term() {
        state.check_term(term)?;
    }
    let leader = state.leader()?;
    state.check_term(term)?;
    Ok(leader)
}

/// Deletes the files of the shard, which is in `state`, unless `term` is before its own. The
/// event loop then ends the shard.
async fn delete<F: Fs + 'static, R: ReplicationProvider + 'static>(
    state: ShardState<F, R>,
    namespace: &str,
    term: i64,
) -> Outcome<F, R, ()> {
    let shard_ctx = Rc::clone(state.shard_ctx());
    let current = state.term();
    if term < current {
        tracing::warn!(
            namespace,
            shard = shard_ctx.id,
            term = current,
            new_term = term,
            "Invalid term when deleting shard"
        );
        return (Some(state), Err(ShardError::TermInvalid { term, current }));
    }
    tracing::info!(
        namespace,
        shard = shard_ctx.id,
        term = current,
        "Deleting shard"
    );
    let (log, db, _) = state.stop().await;
    // They can take a while to go, and are no member any more: a coordinator that asks meanwhile, as
    // it adds this member again, would take them for the new one, caught up
    shard_ctx.become_closed();
    let deleted = async {
        // The log goes first, once the readers of the database have ended, and the database even if
        // the log doesn't
        let log = log.delete().await;
        db.delete().await?;
        log
    };
    let deleted = deleted.await;
    (
        None,
        deleted.map_err(|error| error.change_failed("delete shard failed")),
    )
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
    fn shard_ctx(&self) -> &Rc<ShardContext<F, R>> {
        in_role!(self, role => role.shard_ctx())
    }

    fn reader(&self) -> &DbReader<F> {
        in_role!(self, role => role.reader())
    }

    async fn stop(self) -> OpenFiles<F> {
        in_role!(self, role => role.stop().await)
    }

    fn leader(&self) -> Result<&Leader<F, R>, ShardError> {
        in_role!(self, role => role.leader())
    }

    async fn new_term(
        self,
        term: i64,
        config: Option<&NewTermConfig>,
    ) -> Outcome<F, R, FencedHead> {
        in_role!(self, role => role.new_term(term, config).await)
    }

    async fn become_leader(
        self,
        ctx: &CancellationToken,
        leadership: &Leadership,
    ) -> Outcome<F, R, ()> {
        in_role!(self, role => role.become_leader(ctx, leadership).await)
    }

    async fn truncate(self, term: i64, head_offset: i64) -> Outcome<F, R, i64> {
        in_role!(self, role => role.truncate(term, head_offset).await)
    }

    async fn replicate(
        self,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Outcome<F, R, Promise<Result<(), ShardError>>> {
        in_role!(self, role => role.replicate(term, split, stream).await)
    }

    async fn install_snapshot(
        self,
        ctx: &CancellationToken,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Outcome<F, R, ()> {
        in_role!(self, role => role.install_snapshot(ctx, term, split, stream).await)
    }
}
