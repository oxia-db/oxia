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

use oxia_async::Tasks;
use roble::Fs;

use super::session::Sessions;
use crate::Shard;
use crate::replication::ReplicationProvider;
use crate::state::OpenFiles;
use crate::state::apply_committed::ApplyWorker;
use crate::state::leader::quorum::Quorum;

/// A shard that leads its term: the only role that serves the clients. It proposes their
/// writes to its quorum, which its worker answers once it applied them, and reads from the
/// database.
pub(crate) struct Leader<F: Fs, R> {
    pub(super) shard: Shard<F, R>,
    pub(in crate::state) worker: ApplyWorker<F>,
    pub(super) quorum: Rc<Quorum<F, R>>,
    pub(super) sessions: Rc<Sessions>,
    /// Those that propose on their own: the records of the checksum, and the filter of a split
    /// child. Their context is the one of the leader, the parent of the others.
    pub(super) tasks: Tasks,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Leader<F, R> {
    /// As [`close`](Self::close), of a leader that led: it forgets what the leaders before told it.
    pub(crate) async fn stop(self) -> OpenFiles<F> {
        let (log, db, mut commit) = self.close().await;
        commit.forget_heard();
        (log, db, commit)
    }

    /// Ends the parts of the leader, and gives back the log and the database. The clients that come
    /// from now on hear that the shard doesn't lead. The proposals not applied yet fail, and are
    /// left to the next leader.
    pub(super) async fn close(self) -> OpenFiles<F> {
        let Leader {
            shard,
            worker,
            quorum,
            sessions,
            tasks,
        } = self;
        shard.become_fenced(quorum.term(), quorum.reader.clone());
        tasks.ctx().cancel();
        let (log, commit) = quorum.close().await;
        let db = worker.stop().await;
        // The proposals of the others are answered: they end
        sessions.close().await;
        tasks.close().await;
        (log, db, commit)
    }
}
