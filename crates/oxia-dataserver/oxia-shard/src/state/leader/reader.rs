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

//! The reads of the clients from a leader.

use std::rc::Rc;

use oxia_async::CancellationToken;
use oxia_db::{DatabaseReader, DbReader, Stats};
use roble::Fs;

use super::Leader;
use crate::log::WatchedOffset;

/// What a leader serves the reads with: those of the clients, through their shard, and of the status
/// of the shard. It keeps the database open, as each read of it does.
#[derive(Debug)]
pub(crate) struct LeaderReader<F: Fs> {
    shard: i64,
    db: DbReader<F>,
    committed: WatchedOffset,
    /// Whether the term has notifications.
    notifications_enabled: bool,
    /// The context of the streams of the clients, which outlasts the term.
    streams: Rc<CancellationToken>,
}

impl<F: Fs> LeaderReader<F> {
    /// Reads what `leader` applied, in its term.
    pub(super) fn new<R>(leader: &Leader<F, R>) -> Self {
        let (shard, db) = (&leader.shard, &leader.worker.reader);
        LeaderReader {
            shard: shard.inner.id,
            db: db.clone(),
            committed: leader.quorum.committed.clone(),
            notifications_enabled: db.term().config.notifications_enabled,
            streams: Rc::clone(&shard.inner.streams.borrow()),
        }
    }

    /// The context of the streams of the clients.
    pub(crate) fn streams(&self) -> &Rc<CancellationToken> {
        &self.streams
    }

    /// The statistics of the database.
    pub(crate) async fn stats(&self) -> Stats {
        self.db.stats().await
    }
}
