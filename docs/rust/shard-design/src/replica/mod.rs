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

mod downstream;
mod local;
mod upstream;
pub use downstream::{Downstream, Source, Target};
pub use local::{Local, ResolverReceiver, ResolverSender};
pub use upstream::Upstream;

/// One end of replication on this member, running in tasks of its own.
pub enum Replica {
    /// Applies the committed entries to the state machine.
    Local(Local),
    /// On a follower: takes the entries of the leader.
    Upstream(Upstream),
    /// On a leader: sends the entries to another member.
    Downstream(Downstream),
}
impl Replica {
    /// Stops its tasks, and waits for them.
    pub async fn close(self) {
        match self {
            Replica::Local(local) => local.close().await,
            Replica::Upstream(upstream) => upstream.close().await,
            Replica::Downstream(downstream) => downstream.close().await,
        }
    }
}
