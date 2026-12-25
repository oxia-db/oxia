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

//! One end of the replication of a shard.

use oxia_async::Tasks;

use super::{Downstream, Local, Upstream};

/// One end of the replication of a shard on this member, which runs from the `new` of
/// its variant to its [`close`](Self::close).
#[derive(Debug)]
pub(in crate::shard) enum Replica {
    /// Applies the committed entries to the state machine, on every member.
    Local(Local),
    /// Takes the entries of the leader, on a follower.
    Upstream(Upstream),
    /// Sends the entries to another member, on a leader.
    Downstream(Downstream),
}

impl Replica {
    fn tasks(&self) -> &Tasks {
        match self {
            Replica::Local(local) => &local.tasks,
            Replica::Upstream(upstream) => &upstream.tasks,
            Replica::Downstream(downstream) => &downstream.tasks,
        }
    }

    /// Whether it ended by itself, as the stream of a leader does.
    pub(in crate::shard) fn has_ended(&self) -> bool {
        self.tasks().is_empty()
    }

    /// Ends it, and waits until it has.
    pub(in crate::shard) async fn close(self) {
        self.tasks().close().await;
    }
}
