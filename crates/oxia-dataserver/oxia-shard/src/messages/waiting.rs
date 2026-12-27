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

//! The changes that wait for the control loop of a shard.

use std::cmp::Reverse;

use oxia_db::INVALID_TERM;
use tokio::sync::mpsc::UnboundedReceiver;

use super::{ControlChange, ReplicationChange, ShardChange};

/// The changes that wait for their turn, in the order in which they came: those of the coordinator, and
/// those of the leaders on other servers. The channels bring more of each.
#[expect(
    clippy::vec_box,
    reason = "a channel keeps room for 32 changes, for every shard, and gives them in their boxes"
)]
pub(crate) struct Waiting {
    pub(crate) from_coordinator: UnboundedReceiver<Box<ControlChange>>,
    pub(crate) control: Vec<Box<ControlChange>>,
    pub(crate) from_leaders: UnboundedReceiver<Box<ReplicationChange>>,
    pub(crate) replication: Vec<Box<ReplicationChange>>,
}

impl Waiting {
    pub(crate) fn new(
        from_coordinator: UnboundedReceiver<Box<ControlChange>>,
        from_leaders: UnboundedReceiver<Box<ReplicationChange>>,
    ) -> Self {
        Waiting {
            from_coordinator,
            control: Vec::new(),
            from_leaders,
            replication: Vec::new(),
        }
    }

    /// The change to make next, of a shard in `term`, if its files are open. Those of the coordinator
    /// go first, and of these the latest term that is after the shard's: the others are of earlier
    /// terms, and hear so once they start. The election needs this member. It holds for what came in the
    /// same turn of the loop too, such as a deletion before that term.
    pub(crate) fn next(&mut self, term: Option<i64>) -> Option<ShardChange> {
        let latest = term.and_then(|term| {
            let waiting = self.control.iter().enumerate();
            let later = waiting.filter_map(|(i, c)| Some((c.new_term_after(term)?, Reverse(i))));
            later.max()
        });
        if !self.control.is_empty() {
            let i = latest.map_or(0, |(_, Reverse(i))| i);
            return Some(ShardChange::Control(self.control.remove(i)));
        }
        let has_any = !self.replication.is_empty();
        has_any.then(|| ShardChange::Replication(self.replication.remove(0)))
    }

    /// Has `change` go first of its own.
    pub(crate) fn put_back(&mut self, change: ShardChange) {
        match change {
            ShardChange::Control(change) => self.control.insert(0, change),
            ShardChange::Replication(change) => self.replication.insert(0, change),
        }
    }

    /// Takes out the streams and the snapshots of the leaders that don't say their term.
    pub(crate) fn take_streams_without_term(&mut self) -> Vec<ShardChange> {
        while let Ok(change) = self.from_leaders.try_recv() {
            self.replication.push(change);
        }
        let without_term = self.replication.extract_if(.., |change| {
            let is_stream = !matches!(**change, ReplicationChange::Truncate { .. });
            is_stream && change.term() == INVALID_TERM
        });
        without_term.map(ShardChange::Replication).collect()
    }

    /// Drops those that wait, and those that come from now on: their callers hear that the shard is
    /// closed.
    pub(crate) fn close(&mut self) {
        self.from_coordinator.close();
        self.from_leaders.close();
        while self.from_coordinator.try_recv().is_ok() {}
        while self.from_leaders.try_recv().is_ok() {}
        self.control.clear();
        self.replication.clear();
    }
}
