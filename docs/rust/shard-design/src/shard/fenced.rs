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

use std::cell::Cell;
use std::rc::Rc;

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::{Change, FencedHead, Follower, Leader, ShardEnv, ShardRole, Status};
use crate::error::{Error, Result};
use crate::fanwal::Log;
use crate::log::{EntryId, NO_OFFSET, NO_TERM, ShardLog, Watches};
use crate::oxia_async::Promise;
use crate::quorum::{Leadership, Quorum};
use crate::replica::{Local, Replica};
use crate::rpc::ReplicateReceiver;
use crate::statemachine::{Proposal, Snapshot, StateMachine};

/// In a term, with no leader yet: it takes no write, and tells its head.
pub struct Fenced {
    pub(super) env: Rc<ShardEnv>,
    pub(super) log: Log,
    pub(super) watches: Watches,
    pub(super) state_machine: StateMachine,
    pub(super) local: Replica,
    /// The highest commit offset that a leader told this member. It can be past
    /// what the member holds.
    pub(super) advertised: Rc<Cell<i64>>,
}

impl Fenced {
    pub(super) async fn new(
        env: Rc<ShardEnv>,
        log: Log,
        watches: Watches,
        state_machine: StateMachine,
        advertised: i64,
    ) -> Result<Fenced> {
        let ctx = env.ctx.child_token();
        let local = Local::new(ctx, &log, watches.clone(), state_machine.clone(), None).await?;
        Ok(Fenced {
            env,
            log,
            watches,
            state_machine,
            local: Replica::Local(local),
            advertised: Rc::new(Cell::new(advertised)),
        })
    }

    pub(super) async fn head(&self) -> Result<FencedHead> {
        let applied_offset = self.state_machine.applied_offset();
        let mut head = self.log.last_entry_id().await?;
        if head.offset == NO_OFFSET && applied_offset != NO_OFFSET {
            head = EntryId {
                term: NO_TERM,
                offset: applied_offset,
            };
        }
        let commit_offset = self.advertised.get().max(applied_offset);
        Ok(FencedHead {
            head,
            commit_offset,
        })
    }

    fn check_term(&self, term: i64) -> Result<()> {
        let current = self.term();
        if term == current {
            Ok(())
        } else {
            Err(Error::InvalidTerm { term, current })
        }
    }

    /// Replaces the log and the database with `snapshot`, once nothing uses them.
    pub(super) async fn install(
        env: Rc<ShardEnv>,
        log: Log,
        state_machine: StateMachine,
        snapshot: Snapshot,
    ) -> Change<i64> {
        log.close().await;
        state_machine.close().await;
        let state_machine = StateMachine::open(Some(snapshot));
        let applied_offset = state_machine.applied_offset();
        // New watches too: a watch never goes back, and a snapshot may
        let watches = Watches::at(applied_offset);
        let first = (applied_offset + 1) as u64;
        let log = Log::open(first, env.disk.clone(), watches.commit_watch().clone());
        let fenced = Fenced::new(env, log, watches, state_machine, applied_offset).await;
        let fenced = fenced.expect("a new log opens a cursor at its head");
        (Follower::joined(fenced).into(), Ok(applied_offset))
    }
}

/// Starts the parts of a leader, and returns once every entry of the earlier terms
/// is committed and applied.
async fn lead(
    env: &ShardEnv,
    log: &Log,
    watches: &Watches,
    state_machine: &StateMachine,
    leadership: &Leadership,
    gone: &CancellationToken,
) -> Result<(Replica, Rc<Quorum>)> {
    let applied_offset = state_machine.applied_offset();
    // The promises of this term go to a Local of this term
    let (resolvers, resolved) = mpsc::unbounded_channel();
    let local = Local::new(
        env.ctx.child_token(),
        log,
        watches.clone(),
        state_machine.clone(),
        Some(resolved),
    );
    let local = Replica::Local(local.await?);
    let quorum = Quorum::new(
        env.ctx.child_token(),
        Rc::clone(&env.rpc),
        log.clone(),
        watches.clone(),
        state_machine.clone(),
        leadership,
        resolvers,
    );
    let quorum = match quorum.await {
        Ok(quorum) => Rc::new(quorum),
        Err(error) => {
            local.close().await;
            return Err(error);
        }
    };
    // Counting votes doesn't commit an entry of an earlier term: an entry of this
    // term after it does
    if log.durable_offset() > applied_offset {
        let no_op = async {
            let applied = quorum.propose(|_| Proposal::NoOp)?;
            applied.await.unwrap_or(Err(Error::NotApplied))
        };
        let applied = tokio::select! { biased;
            () = gone.cancelled() => Err(Error::Canceled),
            () = env.ctx.cancelled() => Err(Error::Canceled),
            applied = no_op => applied.map(drop),
        };
        if let Err(error) = applied {
            quorum.close().await;
            local.close().await;
            return Err(error);
        }
    }
    Ok((local, quorum))
}

impl ShardRole for Fenced {
    fn status(&self) -> Status {
        Status::Fenced
    }
    fn term(&self) -> i64 {
        self.state_machine.term()
    }

    async fn new_term(self, term: i64) -> Change<FencedHead> {
        let current = self.term();
        if term < current {
            return (self.into(), Err(Error::InvalidTerm { term, current }));
        }
        if let Err(error) = self.state_machine.update_term(term).await {
            return (self.into(), Err(error));
        }
        let head = self.head().await;
        (self.into(), head)
    }

    async fn become_leader(self, leadership: &Leadership, gone: &CancellationToken) -> Change<()> {
        if let Err(error) = self.check_term(leadership.term) {
            return (self.into(), Err(error));
        }
        let Fenced {
            env,
            log,
            watches,
            state_machine,
            local,
            advertised,
        } = self;
        local.close().await;
        match lead(&env, &log, &watches, &state_machine, leadership, gone).await {
            Ok((local, quorum)) => {
                let leader = Leader {
                    env,
                    log,
                    watches,
                    state_machine,
                    local,
                    quorum,
                };
                (leader.into(), Ok(()))
            }
            Err(error) => {
                let fenced = Fenced::new(env, log, watches, state_machine, advertised.get());
                let fenced = fenced.await.expect("the log is open");
                (fenced.into(), Err(error))
            }
        }
    }

    async fn truncate(self, term: i64, head: EntryId) -> Change<EntryId> {
        if let Err(error) = self.check_term(term) {
            return (self.into(), Err(error));
        }
        let applied_offset = self.state_machine.applied_offset();
        if head.offset < applied_offset {
            let offset = head.offset;
            let error = Error::BelowApplied {
                offset,
                applied_offset,
            };
            return (self.into(), Err(error));
        }
        // Follower only once it worked: until then, the shard stays fenced
        if let Err(error) = self.log.truncate_after(head.offset).await {
            return (self.into(), Err(error.into()));
        }
        let offset = self.log.durable_offset();
        (Follower::joined(self).into(), Ok(EntryId { term, offset }))
    }

    async fn replicate(self, term: i64, stream: ReplicateReceiver) -> Change<Promise<Result<()>>> {
        Follower::waiting(self).replicate(term, stream).await
    }

    async fn install_snapshot(self, term: i64, snapshot: Snapshot) -> Change<i64> {
        if let Err(error) = self.check_term(term) {
            return (self.into(), Err(error));
        }
        let Fenced {
            env,
            log,
            state_machine,
            local,
            ..
        } = self;
        local.close().await;
        Fenced::install(env, log, state_machine, snapshot).await
    }

    async fn close(self) {
        self.local.close().await;
        self.log.close().await;
        self.state_machine.close().await;
    }
}
