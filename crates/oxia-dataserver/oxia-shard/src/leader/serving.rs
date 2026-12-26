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

use oxia_db::Db;
use roble::Fs;

use super::Leader;
use super::session::Sessions;
use crate::leader::quorum::Quorum;
use crate::replica::Offsets;

/// What a leader serves its clients with, which it [publishes](crate::shard::Published) while it
/// leads. A call takes the handles that it needs, and goes on with them while the shard changes:
/// the quorum and the sessions refuse it once the term ends, and the database stays open until the
/// call drops it.
pub(crate) struct Serving<F: Fs, R> {
    /// For the writes.
    pub(crate) quorum: Rc<Quorum<F, R>>,
    pub(crate) sessions: Rc<Sessions>,
    /// For the reads: what a [`Reader`](super::Reader) is made of.
    pub(super) db: Db<F>,
    pub(super) offsets: Offsets,
    pub(super) notifications_enabled: bool,
}

impl<F: Fs, R> Serving<F, R> {
    /// What `leader` serves its clients with.
    pub(super) fn new(leader: &Leader<F, R>) -> Self {
        let replica = &leader.replica;
        Serving {
            quorum: Rc::clone(&leader.quorum),
            sessions: Rc::clone(&leader.sessions),
            db: replica.db().clone(),
            offsets: replica.log().offsets().clone(),
            notifications_enabled: replica.term().config.notifications_enabled,
        }
    }
}
