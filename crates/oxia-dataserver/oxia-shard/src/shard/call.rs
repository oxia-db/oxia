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

//! The calls that a shard takes through its [actor](super::actor), and what each does to it.

use std::rc::Rc;

use oxia_async::{CancellationToken, Promise, Resolver, promise};
use oxia_db::{Database, INVALID_TERM, feature};
use oxia_key::compare::Encoder;
use roble::Fs;

use super::{Changed, ShardRole, ShardState};
use crate::error::ShardError;
use crate::leader::Leader;
use crate::replication::{ReplicationProvider, Stream};
use crate::{FencedHead, Leadership, NewFollower, NewTermConfig, SplitRange};

/// What a test finds in a shard, which it doesn't change.
type Look<F, R> = Box<dyn FnOnce(Option<&ShardState<F, R>>)>;

/// A call to a shard, as its actor takes it.
pub(super) enum Call<F: Fs + 'static, R: ReplicationProvider + 'static> {
    /// Changes the shard, alone.
    Change(Box<Change>),
    /// Looks at the shard as it is between two changes, or at none if its files aren't open.
    #[cfg_attr(
        not(any(test, feature = "test-util")),
        expect(dead_code, reason = "only the tests look at a shard")
    )]
    Look(Look<F, R>),
}

/// What gives the answer of a change to its caller. Dropped without one, it tells them that the
/// shard is closed.
pub(super) struct Answer<T> {
    /// The call, as the server names it, with its shard and its term.
    call: &'static str,
    shard: i64,
    term: i64,
    resolver: Resolver<Result<T, ShardError>>,
}

impl<T> Answer<T> {
    /// What gives the answer of `call`, for `shard` in `term`, and the promise of it.
    pub(super) fn new(
        call: &'static str,
        shard: i64,
        term: i64,
    ) -> (Self, Promise<Result<T, ShardError>>) {
        let (resolver, answered) = promise();
        let answer = Answer {
            call,
            shard,
            term,
            resolver,
        };
        (answer, answered)
    }

    /// Gives `result` to the caller, who logs a failure. This logs it if they are gone: the change
    /// went on without them, and nobody else would hear of it.
    fn resolve(self, result: Result<T, ShardError>) {
        if let Err(Err(error)) = self.resolver.try_resolve(result) {
            tracing::warn!(shard = self.shard, term = self.term, %error, "{} failed", self.call);
        }
    }

    /// Waits until the caller is gone.
    async fn abandoned(&mut self) {
        self.resolver.abandoned().await;
    }
}

/// A change that a caller asks for: the method of the [`ShardHandle`](super::ShardHandle) that has
/// its name, with its arguments, and what gives its answer.
pub(super) enum Change {
    NewTerm {
        namespace: String,
        /// The one after the shard's, without one.
        term: Option<i64>,
        config: Option<NewTermConfig>,
        answer: Answer<FencedHead>,
    },
    BecomeLeader {
        namespace: String,
        leadership: Leadership,
        answer: Answer<()>,
    },
    Truncate {
        namespace: String,
        term: i64,
        head_offset: i64,
        answer: Answer<i64>,
    },
    /// Its answer comes as the stream starts, with the promise of how it ends.
    Replicate {
        namespace: String,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
        answer: Answer<Promise<Result<(), ShardError>>>,
    },
    InstallSnapshot {
        namespace: String,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
        answer: Answer<()>,
    },
    AddFollower {
        new_follower: NewFollower,
        answer: Answer<()>,
    },
    RemoveObserver {
        term: i64,
        follower: String,
        target_shard: i64,
        answer: Answer<()>,
    },
    Freeze {
        term: i64,
        frozen: bool,
        answer: Answer<i64>,
    },
    Delete {
        namespace: String,
        term: i64,
        answer: Answer<()>,
    },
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

impl Change {
    /// The term that the caller says, or [`INVALID_TERM`].
    pub(super) fn term(&self) -> i64 {
        match self {
            Change::BecomeLeader { leadership, .. } => leadership.term,
            Change::AddFollower { new_follower, .. } => new_follower.term,
            Change::NewTerm { term, .. } => term.unwrap_or(INVALID_TERM),
            Change::Truncate { term, .. }
            | Change::Replicate { term, .. }
            | Change::InstallSnapshot { term, .. }
            | Change::RemoveObserver { term, .. }
            | Change::Freeze { term, .. }
            | Change::Delete { term, .. } => *term,
        }
    }

    /// The term that it fences the shard in, if it is after `term`, and if this binary supports the
    /// features that it pins: the shard refuses it otherwise.
    pub(super) fn new_term_after(&self, term: i64) -> Option<i64> {
        let Change::NewTerm {
            term: Some(new),
            config,
            ..
        } = self
        else {
            return None;
        };
        let pinned = config.iter().flat_map(|config| &config.features);
        let is_taken = *new > term && feature::unsupported(pinned.copied()).is_empty();
        is_taken.then_some(*new)
    }

    /// The namespace, and the key sorting if any, that a shard whose files aren't open opens them
    /// with first. None for a change that only a leader takes.
    pub(super) fn opens_with(&self) -> Option<(&str, Option<Encoder>)> {
        match self {
            Change::NewTerm {
                namespace, config, ..
            } => {
                let key_sorting = config.as_ref().and_then(|config| config.key_sorting);
                Some((namespace, key_sorting))
            }
            Change::BecomeLeader { namespace, .. }
            | Change::Truncate { namespace, .. }
            | Change::Replicate { namespace, .. }
            | Change::InstallSnapshot { namespace, .. }
            | Change::Delete { namespace, .. } => Some((namespace, None)),
            Change::AddFollower { .. } | Change::RemoveObserver { .. } | Change::Freeze { .. } => {
                None
            }
        }
    }

    /// Answers with `error`, without a change.
    pub(super) fn refuse(self, error: ShardError) {
        match self {
            Change::NewTerm { answer, .. } => answer.resolve(Err(error)),
            Change::Replicate { answer, .. } => answer.resolve(Err(error)),
            Change::Truncate { answer, .. } | Change::Freeze { answer, .. } => {
                answer.resolve(Err(error))
            }
            Change::BecomeLeader { answer, .. }
            | Change::InstallSnapshot { answer, .. }
            | Change::AddFollower { answer, .. }
            | Change::RemoveObserver { answer, .. }
            | Change::Delete { answer, .. } => answer.resolve(Err(error)),
        }
    }

    /// Changes the shard, which is in `state`. What waits for another server does so in `ctx`,
    /// the context of the change.
    ///
    /// The large changes are in boxes of their own: a task has room for the largest, and moving it
    /// about would take most of a stack.
    pub(super) async fn run<F: Fs + 'static, R: ReplicationProvider + 'static>(
        self,
        ctx: &CancellationToken,
        state: ShardState<F, R>,
    ) -> Ended<F, R> {
        match self {
            Change::NewTerm {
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
            Change::BecomeLeader {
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
            Change::Truncate {
                term,
                head_offset,
                answer,
                ..
            } => Ended::new(Box::pin(state.truncate(term, head_offset)).await, answer),
            Change::Replicate {
                term,
                split,
                stream,
                answer,
                ..
            } => Ended::new(Box::pin(state.replicate(term, split, stream)).await, answer),
            Change::InstallSnapshot {
                term,
                split,
                stream,
                answer,
                ..
            } => {
                let installed = Box::pin(state.install_snapshot(ctx, term, split, stream)).await;
                Ended::new(installed, answer)
            }
            Change::AddFollower {
                new_follower,
                answer,
            } => {
                let added = match leader_in(&state, new_follower.term) {
                    Ok(leader) => leader.add_follower(ctx, &new_follower).await,
                    Err(error) => Err(error),
                };
                Ended::new((Some(state), added), answer)
            }
            Change::RemoveObserver {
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
            Change::Freeze {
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
            Change::Delete {
                namespace,
                term,
                answer,
            } => Ended::new(Box::pin(delete(state, &namespace, term)).await, answer),
        }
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
