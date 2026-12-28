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

//! The data servers of the cluster, as `oxiad/coordinator/controller/dataserver` is in Go: the health of
//! each one, the handshake that binds it to the cluster, the assignments of the shards that it gets, and
//! its drain once it leaves.
//!
//! A [`DataServerController`] has the state of one data server. It has no event loop: its workers wait for
//! the data server, the metadata or the clock, then change the state.

mod assignments;
mod data_server_controller;
mod drain;
mod health;
mod policy;
mod stored;

pub use self::data_server_controller::DataServerController;
pub use self::policy::HealthCheckPolicy;
pub use self::stored::stored_data_servers;

#[cfg(test)]
#[path = "../test/dataserver/mod.rs"]
mod tests;

/// What a [`DataServerController`] tells its owner of the data server `name`, as Go's
/// `DataServerEventListener`. Its workers call it, and close waits for them: an owner that closes the
/// controller does it in a task of its own.
pub trait DataServerListener {
    /// The data server is unavailable: the shards that it leads need another leader.
    fn became_unavailable(&self, name: &str);

    /// The data server failed another health check, and was unavailable before it. One that is back can be elected before
    /// its next check, at most about a minute later: if it is gone by then, nothing else tells the shards that it leads.
    fn keeps_failing(&self, name: &str);

    /// The data server answers again, after its health watch broke or a probe failed: it may have restarted before
    /// anything found out, and then it leads no shard any more.
    fn maybe_restarted(&self, name: &str);

    /// A handshake said that the data server supports other features than those known before: it is the
    /// first one, or the data server runs another version since.
    fn features_discovered(&self, name: &str);

    /// The data server is drained, and stored so: its controller has nothing left to do.
    fn became_drained(&self, name: &str);
}
