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

use std::rc::Rc;

use tokio_util::sync::CancellationToken;

use super::{Change, Fenced, FencedHead, ShardRole, Status};
use crate::error::{Error, Result};
use crate::log::{EntryId, NO_TERM, ShardLog};
use crate::oxia_async::{Promise, promise};
use crate::quorum::Leadership;
use crate::replica::{Replica, Upstream};
use crate::rpc::ReplicateReceiver;
use crate::statemachine::Snapshot;

/// Follows the leader of its term.
pub struct Follower {
    pub(super) fenced: Fenced,
    /// The stream of the leader, while there is one.
    upstream: Option<Replica>,
    /// Whether the leader truncated it, sent it a snapshot, or an entry.
    joined: bool,
}
impl Follower {
    /// The leader truncated it, or sent it a snapshot.
    pub(super) fn joined(fenced: Fenced) -> Follower {
        Follower::new(fenced, true)
    }
    /// It has a stream of the leader, and no entry from it yet.
    pub(super) fn waiting(fenced: Fenced) -> Follower {
        Follower::new(fenced, false)
    }
    fn new(fenced: Fenced, joined: bool) -> Follower {
        // Another member leads now: the streams that clients opened here end
        fenced.state_machine.end_streams();
        Follower {
            fenced,
            upstream: None,
            joined,
        }
    }
    /// Ends the stream, and waits for the entries in flight.
    async fn fence(self) -> Fenced {
        if let Some(upstream) = self.upstream {
            upstream.close().await;
        }
        self.fenced
    }
}
impl ShardRole for Follower {
    fn status(&self) -> Status {
        // As Go: a stream alone doesn't make a follower, its first entry does
        let holds_more = self.fenced.log.next() > self.fenced.state_machine.applied_offset() + 1;
        if self.joined || holds_more {
            Status::Follower
        } else {
            Status::Fenced
        }
    }
    fn term(&self) -> i64 {
        self.fenced.term()
    }
    async fn new_term(self, term: i64) -> Change<FencedHead> {
        let current = self.term();
        if term < current {
            return (self.into(), Err(Error::InvalidTerm { term, current }));
        }
        self.fence().await.new_term(term).await
    }
    async fn become_leader(self, leadership: &Leadership, gone: &CancellationToken) -> Change<()> {
        self.fence().await.become_leader(leadership, gone).await
    }
    async fn truncate(self, _: i64, _: EntryId) -> Change<EntryId> {
        let status = self.status();
        (self.into(), Err(Error::InvalidStatus(status)))
    }
    async fn replicate(
        mut self,
        term: i64,
        stream: ReplicateReceiver,
    ) -> Change<Promise<Result<()>>> {
        let current = self.term();
        if term != NO_TERM && term != current {
            return (self.into(), Err(Error::InvalidTerm { term, current }));
        }
        // A new stream of the leader takes the place of the one before
        if let Some(upstream) = self.upstream.take() {
            upstream.close().await;
        }
        let (ended, promise) = promise();
        let Fenced {
            env,
            log,
            watches,
            advertised,
            ..
        } = &self.fenced;
        let ctx = env.ctx.child_token();
        let upstream = Upstream::new(
            ctx,
            current,
            log.clone(),
            watches.clone(),
            Rc::clone(advertised),
            stream,
            ended,
        );
        match upstream.await {
            Ok(upstream) => {
                self.upstream = Some(Replica::Upstream(upstream));
                (self.into(), Ok(promise))
            }
            Err(error) => (self.into(), Err(error)),
        }
    }
    async fn install_snapshot(self, term: i64, snapshot: Snapshot) -> Change<i64> {
        self.fence().await.install_snapshot(term, snapshot).await
    }
    async fn close(self) {
        self.fence().await.close().await;
    }
}
