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

//! How a state makes each change that the event loop gives it.

use std::rc::Rc;

use oxia_async::CancellationToken;
use roble::Fs;

use crate::change::{Answer, ControlChange, ReplicationChange, ShardChange, give};
use crate::context::ShardContext;
use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::state::{Outcome, ShardState};

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardState<F, R> {
    /// Makes `change`, and gives back what it ended with. What waits for another server does so in
    /// `ctx`, the context of the change.
    ///
    /// The large changes are in boxes of their own: a task has room for the largest, and moving it
    /// about would take most of a stack.
    pub(crate) async fn make_change(
        self,
        shard_ctx: &Rc<ShardContext<F, R>>,
        ctx: &CancellationToken,
        change: ShardChange,
    ) -> EndedChange<F, R> {
        match change {
            ShardChange::Control(change) => self.make_control(shard_ctx, ctx, *change).await,
            ShardChange::Replication(change) => {
                self.make_replication(shard_ctx, ctx, *change).await
            }
        }
    }

    async fn make_control(
        self,
        shard_ctx: &Rc<ShardContext<F, R>>,
        ctx: &CancellationToken,
        change: ControlChange,
    ) -> EndedChange<F, R> {
        match change {
            ControlChange::NewTerm {
                term,
                config,
                answer,
                ..
            } => {
                let fenced = Box::pin(self.new_term(shard_ctx, term, config.as_ref())).await;
                EndedChange::new(fenced, answer)
            }
            ControlChange::BecomeLeader {
                leadership,
                mut answer,
                ..
            } => {
                let mut led = Box::pin(self.become_leader(shard_ctx, ctx, &leadership));
                let outcome = tokio::select! {
                    biased;
                    outcome = &mut led => outcome,
                    // The others go on without their caller. Go's election ends with its call
                    () = answer.abandoned() => {
                        ctx.cancel();
                        led.await
                    }
                };
                EndedChange::new(outcome, answer)
            }
            ControlChange::AddFollower {
                new_follower,
                answer,
            } => {
                let added = match self.leader_in(shard_ctx, new_follower.term) {
                    Ok(leader) => leader.add_follower(ctx, &new_follower).await,
                    Err(error) => Err(error),
                };
                EndedChange::new((Some(self), added), answer)
            }
            ControlChange::RemoveObserver {
                term,
                follower,
                target_shard,
                answer,
            } => {
                let removed = match self.leader_in(shard_ctx, term) {
                    Ok(leader) => {
                        let quorum = leader.quorum();
                        quorum.remove_observer(&follower, target_shard).await
                    }
                    Err(error) => Err(error),
                };
                EndedChange::new((Some(self), removed), answer)
            }
            ControlChange::Freeze {
                term,
                frozen,
                answer,
            } => {
                let head_offset = match self.leader_in(shard_ctx, term) {
                    Ok(leader) => leader.freeze(frozen).await,
                    Err(error) => Err(error),
                };
                EndedChange::new((Some(self), head_offset), answer)
            }
            ControlChange::Delete {
                namespace,
                term,
                answer,
            } => {
                let deleted = Box::pin(self.delete(shard_ctx, &namespace, term)).await;
                let is_deleted = deleted.1.is_ok();
                EndedChange {
                    is_deleted,
                    ..EndedChange::new(deleted, answer)
                }
            }
        }
    }

    async fn make_replication(
        self,
        shard_ctx: &Rc<ShardContext<F, R>>,
        ctx: &CancellationToken,
        change: ReplicationChange,
    ) -> EndedChange<F, R> {
        match change {
            ReplicationChange::Truncate {
                term,
                head_offset,
                answer,
                ..
            } => {
                let truncated = Box::pin(self.truncate(shard_ctx, term, head_offset)).await;
                EndedChange::new(truncated, answer)
            }
            ReplicationChange::Replicate {
                term,
                split,
                stream,
                answer,
                ..
            } => {
                let started = Box::pin(self.replicate(shard_ctx, term, split, stream)).await;
                EndedChange::new(started, answer)
            }
            ReplicationChange::InstallSnapshot {
                term,
                split,
                stream,
                answer,
                ..
            } => {
                let installed = self.install_snapshot(shard_ctx, ctx, term, split, stream);
                EndedChange::new(Box::pin(installed).await, answer)
            }
        }
    }
}

/// A change that ended.
pub(crate) struct EndedChange<F: Fs + 'static, R: ReplicationProvider + 'static> {
    /// The shard in its next state, or none if its files are closed.
    pub(crate) state: Option<Box<ShardState<F, R>>>,
    /// Whether the files of the shard are gone, so that the loop has to end it. Without them for
    /// another reason, as after a deletion that failed, the next change opens them again.
    pub(crate) is_deleted: bool,
    /// Gives the answer, once the loop has the shard back: whoever hears it finds the shard in
    /// its next state. It gives back an error that nobody heard, as [`give`] does.
    pub(crate) answer: Box<dyn FnOnce() -> Result<(), ShardError>>,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> EndedChange<F, R> {
    fn new<T: 'static>((state, result): Outcome<F, R, T>, answer: Answer<T>) -> Self {
        EndedChange {
            state: state.map(Box::new),
            is_deleted: false,
            answer: Box::new(move || give(answer, result)),
        }
    }
}
