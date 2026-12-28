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

use crate::io::oxia::proto::v1::DataServerStatus;

use super::*;

/// Go's TestIsRemoved, and a data server that isn't stored.
#[test]
fn test_is_removed() {
    let has_left = |state: DataServerState| {
        let data_server = DataServerStatus {
            state: state.into(),
            ..Default::default()
        };
        let status = ClusterStatus {
            data_servers: [("s1".to_owned(), data_server)].into(),
            ..Default::default()
        };
        assert!(!status.has_left("s2"));
        status.has_left("s1")
    };
    assert!(!has_left(DataServerState::DATA_SERVER_STATE_UNSPECIFIED));
    assert!(!has_left(DataServerState::DATA_SERVER_STATE_RUNNING));
    assert!(has_left(DataServerState::DATA_SERVER_STATE_DRAINING));
    assert!(has_left(DataServerState::DATA_SERVER_STATE_DRAINED));
}
