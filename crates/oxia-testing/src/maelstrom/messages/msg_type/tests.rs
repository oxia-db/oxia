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

use serde_json::json;

use crate::maelstrom::messages::MsgType;

#[test]
fn test_msg_type_kinds() {
    let requests = [
        "term-req",
        "truncate-req",
        "leader-req",
        "add-follower-req",
        "health",
        "get-status",
        "delete-shard-req",
    ];
    let responses = [
        "term-resp",
        "truncate-resp",
        "leader-resp",
        "add-follower-resp",
        "health-ok",
        "status",
        "delete-shard-resp",
    ];
    let streams = ["add-entry", "ack", "stream-error", "shards", "shards-ack"];
    let others = [
        "init", "error", "write", "write_ok", "read", "read_ok", "cas", "cas_ok", "echo",
    ];
    let kinds = |name: &str| {
        let msg_type: MsgType = serde_json::from_value(json!(name)).unwrap();
        assert_eq!(msg_type.to_string(), name);
        (
            msg_type.is_oxia_request(),
            msg_type.is_oxia_response(),
            msg_type.is_oxia_stream_request(),
        )
    };
    for name in requests {
        assert_eq!(kinds(name), (true, false, false), "{name}");
    }
    for name in responses {
        assert_eq!(kinds(name), (false, true, false), "{name}");
    }
    for name in streams {
        assert_eq!(kinds(name), (false, false, true), "{name}");
    }
    for name in others {
        assert_eq!(kinds(name), (false, false, false), "{name}");
    }
}
