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

use super::*;

/// Of the methods for one shard, those that may have it assigned to a slot.
#[test]
fn test_may_assign_shard() {
    let coordination = "/replication.OxiaCoordination";
    let replication = "/replication.OxiaLogReplication";
    let client = "/io.oxia.proto.v1.OxiaClient";
    let former = "/io.streamnative.oxia.proto.OxiaClient";
    for (service, method, may_assign) in [
        (coordination, "NewTerm", true),
        (coordination, "BecomeLeader", true),
        (coordination, "DeleteShard", true),
        (coordination, "AddFollower", false),
        (coordination, "RemoveObserver", false),
        (coordination, "FreezeShard", false),
        (coordination, "GetStatus", false),
        (replication, "Truncate", true),
        (replication, "Replicate", true),
        (replication, "SendSnapshot", true),
        (client, "Write", false),
        (client, "WriteStream", false),
        (client, "Read", false),
        (client, "List", false),
        (client, "RangeScan", false),
        (client, "GetSequenceUpdates", false),
        (client, "GetNotifications", false),
        (client, "CreateSession", false),
        (client, "KeepAlive", false),
        (client, "CloseSession", false),
        (former, "Write", false),
    ] {
        let path = format!("{service}/{method}");
        assert_eq!(may_assign_shard(&path), may_assign, "{path}");
    }
}
