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

//! What the status of the cluster says of a data server.

use crate::io::oxia::proto::v1::{ClusterStatus, DataServerState};

#[cfg(test)]
#[path = "../test/metadata_ext/status.rs"]
mod tests;

impl ClusterStatus {
    /// Whether the data server of this name was removed from the cluster: it is drained, or being drained, as
    /// Go's `IsRemoved`. Its name stays taken until its drain is confirmed.
    #[must_use]
    pub fn has_left(&self, data_server: &str) -> bool {
        let data_server = self.data_servers.get(data_server);
        let state = data_server.and_then(|data_server| data_server.state.as_known());
        matches!(
            state,
            Some(
                DataServerState::DATA_SERVER_STATE_DRAINING
                    | DataServerState::DATA_SERVER_STATE_DRAINED
            )
        )
    }
}
