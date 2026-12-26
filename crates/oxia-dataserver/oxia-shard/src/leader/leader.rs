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

//! The leader of a shard: its parts, and the calls to it.

use std::rc::Rc;

use oxia_async::{CancellationToken, Promise};
use oxia_db::INVALID_TERM;
use roble::Fs;

use crate::error::ShardError;
use crate::fenced::{Fenced, check_new_term, fence};
use crate::files::Files;
use crate::leader::quorum::Quorum;
use crate::log::Log;
use crate::replica::Replica;
use crate::rpc::{ReplicationRpc, Stream};
use crate::shard::{Changed, ShardRole};
use crate::{FencedHead, Leadership, NewTermConfig, Role};

/// A shard that leads its term: the only role that serves the clients. It proposes their
/// writes to its quorum, which its replica answers once it applied them, and reads from the
/// database.
pub(crate) struct Leader<F: Fs, R> {
    pub(super) replica: Replica<F, R>,
    pub(super) quorum: Rc<Quorum<F, R>>,
    /// The log, which the quorum gives back as it ends.
    pub(super) log: Promise<Log>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Leader<F, R> {
    /// Ends the parts of the leader, and gives back the files. The clients that come from now on
    /// hear that the shard doesn't lead. The proposals not applied yet fail, and are left to the
    /// next leader.
    pub(super) async fn close(self) -> Files<F, R> {
        let Leader {
            mut replica,
            quorum,
            log,
        } = self;
        replica.publish(Role::Fenced);
        let log = quorum.close(log).await;
        replica.stop().await;
        Files { log, replica }
    }

    /// Stops leading, for another leader of the same term, as Go's.
    async fn step_down(self) -> Fenced<F, R> {
        Fenced::new(self.stop().await)
    }

    fn check_stream_term(&self, term: i64) -> Result<(), ShardError> {
        if term == INVALID_TERM {
            return Ok(());
        }
        self.replica.check_term(term)
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardRole<F, R> for Leader<F, R> {
    fn replica(&self) -> &Replica<F, R> {
        &self.replica
    }

    async fn stop(self) -> Files<F, R> {
        let mut files = self.close().await;
        files.log.forget_heard();
        files
    }

    async fn new_term(
        self,
        term: i64,
        config: Option<&NewTermConfig>,
    ) -> Changed<F, R, FencedHead> {
        if let Err(error) = check_new_term(&self.replica, term, config) {
            return (Some(self.into()), Err(error));
        }
        if term == self.replica.term().number {
            // It left the fence of its term
            let role = Role::Leader;
            return (Some(self.into()), Err(ShardError::InvalidStatus { role }));
        }
        fence(self.stop().await, term, config).await
    }

    async fn become_leader(self, _: &Leadership, _: &CancellationToken) -> Changed<F, R, ()> {
        let role = Role::Leader;
        (Some(self.into()), Err(ShardError::InvalidStatus { role }))
    }

    async fn truncate(self, term: i64, head_offset: i64) -> Changed<F, R, i64> {
        if let Err(error) = self.replica.check_term(term) {
            return (Some(self.into()), Err(error));
        }
        self.step_down().await.truncate(term, head_offset).await
    }

    async fn replicate(
        self,
        term: i64,
        stream: Stream,
    ) -> Changed<F, R, Promise<Result<(), ShardError>>> {
        if let Err(error) = self.check_stream_term(term) {
            return (Some(self.into()), Err(error));
        }
        self.step_down().await.replicate(term, stream).await
    }

    async fn install_snapshot(
        self,
        term: i64,
        stream: Stream,
        ctx: &CancellationToken,
    ) -> Changed<F, R, ()> {
        if let Err(error) = self.check_stream_term(term) {
            return (Some(self.into()), Err(error));
        }
        let fenced = self.step_down().await;
        fenced.install_snapshot(term, stream, ctx).await
    }
}
