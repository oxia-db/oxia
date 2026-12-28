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

//! What a leader serves its clients with.

use crate::replication::ReplicationProvider;
use std::cell::Cell;
use std::rc::Rc;

use oxia_db::{DatabaseReader, Term};
use roble::Fs;

use super::session::Sessions;
use super::{Leader, LeaderReader};
use crate::log::{LogReader, WatchedOffset};
use crate::state::leader::quorum::Quorum;
use crate::{Role, ShardStatus};

/// What a leader serves its clients with, which it [shows](crate::shard::View) while it
/// leads. A call goes on with it, or with a part of it, while the shard changes: the quorum and the
/// sessions refuse it once the term ends, and the database stays open until the call drops the
/// reader.
pub(crate) struct Serving<F: Fs + 'static, R: ReplicationProvider + 'static> {
    /// For the writes.
    pub(crate) quorum: Rc<Quorum<F, R>>,
    pub(crate) sessions: Rc<Sessions>,
    /// For the reads.
    pub(crate) reader: LeaderReader<F>,
    pub(super) log: LogReader,
    pub(super) committed: WatchedOffset,
    pub(super) term: Term,
    /// Whether the writes are frozen, for a split.
    pub(crate) is_frozen: Cell<bool>,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Serving<F, R> {
    /// What `leader` serves its clients with.
    pub(super) fn new(leader: &Leader<F, R>) -> Self {
        Serving {
            quorum: Rc::clone(&leader.quorum),
            sessions: Rc::clone(&leader.sessions),
            reader: LeaderReader::new(leader),
            log: leader.quorum.reader.clone(),
            committed: leader.quorum.committed.clone(),
            term: leader.worker.reader.term(),
            is_frozen: Cell::new(false),
        }
    }

    /// The status of the shard, without the statistics of its database, which take a while.
    pub(crate) fn status(&self) -> ShardStatus {
        ShardStatus {
            term: self.term.number,
            role: Role::Leader,
            head_offset: self.log.durable_offset(),
            commit_offset: self.committed.get(),
            stats: None,
            term_features: Some(self.term.config.features.clone()),
        }
    }
}
