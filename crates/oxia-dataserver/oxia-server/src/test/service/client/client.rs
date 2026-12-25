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

use oxia_dsdp::error::ShardError;
use oxia_dsdp::shard::term::Role;

use super::complain;
use crate::service::client::tests::capture_logs;

#[test]
fn test_log_failure() {
    let logs = capture_logs(|| {
        complain("Failed", ShardError::DatabaseReplaced);
        complain(
            "Redirected",
            ShardError::NotLeader {
                role: Role::Follower,
            },
        );
        complain("Unavailable", ShardError::Closed);
        complain("Cancelled", ShardError::Cancelled);
    });
    assert_eq!(logs.len(), 3, "{logs:?}");
    assert!(logs[0].contains("WARN"), "{logs:?}");
    assert!(logs[0].contains("Failed error="), "{logs:?}");
    assert!(logs[1].contains("DEBUG"), "{logs:?}");
    assert!(logs[1].contains("Redirected"), "{logs:?}");
    assert!(logs[2].contains("DEBUG"), "{logs:?}");
    assert!(logs[2].contains("Unavailable"), "{logs:?}");
}
