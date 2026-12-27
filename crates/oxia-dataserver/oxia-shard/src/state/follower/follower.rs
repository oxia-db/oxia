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

//! A shard that follows the leader of its term.

use std::rc::Rc;

use oxia_async::Promise;
use oxia_db::{Database, DatabaseReader, DbReader};
use roble::Fs;

use super::upstream::Upstream;
use crate::SplitRange;
use crate::change::Stream;
use crate::context::ShardContext;
use crate::error::ShardError;
use crate::storage::OpenFiles;

/// A shard that takes the entries of the leader of its term, and applies those that the
/// leader committed.
pub(crate) struct Follower<F: Fs> {
    /// What has the log and the database, for the entries of the streams of the leader.
    upstream: Upstream<F>,
    /// The range of the split child that the member observes the parent for, in this term.
    pub(in crate::state) split: Option<SplitRange>,
}

impl<F: Fs + 'static> Follower<F> {
    /// The follower of `files`, whose role ended: it has nothing of the leader yet, and keeps
    /// only what is in the range of `split`, if any, of what it applies.
    pub(crate) fn new<R: 'static>(
        shard_ctx: &Rc<ShardContext<F, R>>,
        files: OpenFiles<F>,
        split: Option<SplitRange>,
    ) -> Self {
        // Another member leads: the streams that the clients opened here end
        let next = Rc::new(shard_ctx.tasks.ctx().child_token());
        shard_ctx.opened().streams.replace(next).cancel();
        // A stream alone makes no follower, as in Go: its first entry does, or a truncation, or a snapshot
        let (log, db, _) = &files;
        shard_ctx.become_fenced(db.reader().term().number, log.reader().clone());
        let hash_range = split.as_ref().map(|split| split.hash_range.clone());
        let upstream = Upstream::new(Rc::clone(shard_ctx), files, hash_range);
        Follower { upstream, split }
    }

    /// Takes the entries of `stream`, in place of the one before. The promise is kept once `stream`
    /// ends.
    pub(crate) fn follow(&mut self, stream: Stream) -> Promise<Result<(), ShardError>> {
        self.upstream.follow(stream)
    }

    /// The database, for everyone who reads it.
    pub(crate) fn reader(&self) -> &DbReader<F> {
        self.upstream.reader()
    }

    pub(crate) async fn stop(self) -> OpenFiles<F> {
        self.upstream.close().await
    }

    /// Whether a stream of the leader is open.
    pub(crate) fn is_streaming(&self) -> bool {
        self.upstream.is_streaming()
    }
}
