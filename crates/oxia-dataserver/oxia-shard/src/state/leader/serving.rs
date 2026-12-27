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

use std::rc::Rc;

use oxia_db::Term;
use roble::Fs;

use super::session::Sessions;
use super::{Leader, ReplicaReader};
use crate::metrics::CountedLeader;
use crate::state::leader::quorum::Quorum;
use crate::storage::log::LogReader;
use crate::{Role, ShardStatus};

/// What a leader serves its clients with, which it [publishes](crate::published::Published) while it
/// leads. A call takes the handles that it needs, and goes on with them while the shard changes:
/// the quorum and the sessions refuse it once the term ends, and the database stays open until the
/// call drops it.
pub(crate) struct Serving<F: Fs, R> {
    /// For the writes.
    pub(crate) quorum: Rc<Quorum<F, R>>,
    pub(crate) sessions: Rc<Sessions>,
    /// For the reads.
    pub(crate) replica: Rc<ReplicaReader<F>>,
    pub(super) log: LogReader,
    pub(super) term: Term,
    /// Whether the writes are frozen, for a split.
    pub(crate) is_frozen: bool,
    /// The shard counts as a leader for as long as it publishes this.
    _counted: CountedLeader,
}

impl<F: Fs + 'static, R: 'static> Serving<F, R> {
    /// What `leader` serves its clients with.
    pub(super) fn new(leader: &Leader<F, R>) -> Self {
        let replica = &leader.replica;
        Serving {
            quorum: Rc::clone(&leader.quorum),
            sessions: Rc::clone(&leader.sessions),
            replica: Rc::new(ReplicaReader::new(replica)),
            log: replica.log().clone(),
            term: replica.term().clone(),
            is_frozen: false,
            _counted: leader.quorum.env().config.leaders.count_one(),
        }
    }

    /// The status of the shard, without the statistics of its database, which take a while.
    pub(crate) fn status(&self) -> ShardStatus {
        ShardStatus {
            term: self.term.number,
            role: Role::Leader,
            head_offset: self.log.durable_offset(),
            commit_offset: self.log.quorum_commit_offset(),
            stats: None,
            term_features: Some(self.term.config.features.clone()),
        }
    }
}
