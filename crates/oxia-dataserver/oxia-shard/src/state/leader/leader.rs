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

use oxia_async::{Promise, Tasks};
use oxia_db::DbReader;
use roble::Fs;

use super::Serving;
use crate::director::CountedLeader;
use crate::error::ShardError;
use crate::log::LogReader;
use crate::replication::ReplicationProvider;
use crate::state::apply_committed::ApplyWorker;
use crate::state::fenced::{Fenced, check_new_term, fence};
use crate::state::follower::snapshot::SnapshotStream;
use crate::state::state::{check_stream_term, check_term};
use crate::state::{OpenFiles, Outcome, State, Stream};
use crate::{FencedHead, NewTermConfig, Role, Shard, ShardStatus, SplitRange};

/// A shard that leads its term: the only role that serves the clients. It proposes their
/// writes to its quorum, which its worker answers once it applied them, and reads from the
/// database, by what it [serves](Serving) them with.
pub(crate) struct Leader<F: Fs + 'static, R: ReplicationProvider + 'static> {
    pub(super) shard: Shard<F, R>,
    pub(in crate::state) worker: ApplyWorker<F>,
    pub(crate) serving: Rc<Serving<F, R>>,
    /// Those that propose on their own: the records of the checksum, and the filter of a split
    /// child. Their context is the one of the leader, the parent of the others.
    pub(super) tasks: Tasks,
    /// It counts as a leader for as long as it is there, and no longer for a call that holds what it serves.
    pub(super) _counted: CountedLeader,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Leader<F, R> {
    /// Ends the parts of the leader, and gives back the log and the database. The clients that come
    /// from now on hear that the shard doesn't lead. The proposals not applied yet fail, and are
    /// left to the next leader.
    pub(super) async fn close(self) -> OpenFiles<F> {
        let Leader {
            worker,
            serving,
            tasks,
            ..
        } = self;
        tasks.ctx().cancel();
        let (log, commit) = serving.quorum.close().await;
        let db = worker.stop().await;
        // The proposals of the others are answered: they end
        serving.sessions.close().await;
        tasks.close().await;
        (log, db, commit)
    }
}

/// It steps down for what another leader of its term asks: it stops, and goes on as a fenced one.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> State<F, R> for Leader<F, R> {
    fn role(&self) -> Role {
        Role::Leader
    }

    fn reader(&self) -> &DbReader<F> {
        &self.worker.reader
    }

    fn log(&self) -> &LogReader {
        &self.serving.quorum.reader
    }

    fn status(&self) -> ShardStatus {
        self.serving.status()
    }

    fn leader_in(&self, term: i64) -> Result<Rc<Serving<F, R>>, ShardError> {
        check_term(term, self.term())?;
        Ok(Rc::clone(&self.serving))
    }

    /// It forgets what the leaders before told it.
    async fn stop(self) -> OpenFiles<F> {
        let (log, db, mut commit) = self.close().await;
        commit.forget_heard();
        (log, db, commit)
    }

    /// It left the fence of its own term.
    async fn new_term(
        self,
        shard: &Shard<F, R>,
        term: i64,
        config: Option<&NewTermConfig>,
    ) -> Outcome<F, R, FencedHead> {
        let current = self.term();
        if let Err(error) = check_new_term(shard, current, term, config) {
            return self.refuse(error);
        }
        if term == current {
            let role = Role::Leader;
            return self.refuse(ShardError::RoleInvalid { role });
        }
        fence(shard, self.stop().await, term, config).await
    }

    async fn truncate(
        self,
        shard: &Shard<F, R>,
        term: i64,
        head_offset: i64,
    ) -> Outcome<F, R, i64> {
        if let Err(error) = check_term(term, self.term()) {
            return self.refuse(error);
        }
        let fenced = Fenced::new(shard, self.stop().await);
        fenced.truncate(shard, term, head_offset).await
    }

    async fn replicate(
        self,
        shard: &Shard<F, R>,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Outcome<F, R, Promise<Result<(), ShardError>>> {
        if let Err(error) = check_stream_term(term, self.term()) {
            return self.refuse(error);
        }
        let fenced = Fenced::new(shard, self.stop().await);
        fenced.replicate(shard, term, split, stream).await
    }

    /// It is fenced while it waits for the first chunk, which may never come.
    async fn install_snapshot(
        self,
        shard: &Shard<F, R>,
        term: i64,
        split: Option<SplitRange>,
        stream: SnapshotStream,
    ) -> Outcome<F, R, ()> {
        if let Err(error) = check_stream_term(term, self.term()) {
            return self.refuse(error);
        }
        let fenced = Fenced::new(shard, self.stop().await);
        fenced.install_snapshot(shard, term, split, stream).await
    }
}
