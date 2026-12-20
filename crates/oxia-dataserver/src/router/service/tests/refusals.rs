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

use oxia_common::constant::ProtocolError;
use oxia_common::rpc::grpc::Status;

use super::fixtures::{
    Core, FREEZE_SHARD, GET_INFO, REPLICATE, answer, connect, drop_call, expected, simulate, start,
    start_open,
};

#[test]
fn test_internal_get_info_rejected_while_uninitialized() {
    simulate(|runtime| async move {
        let core = Core::new(&runtime, 1, drop_call);
        let client = connect(&runtime, core.internal(None)).await;
        let (response, _send) = start(&client, GET_INFO, &[], &[b""]).await;
        let (_, (code, _, _)) = answer(response).await;
        assert_eq!(code, "14");
    });
}

#[test]
fn test_internal_protected_rpc_rejected_while_uninitialized() {
    simulate(|runtime| async move {
        let core = Core::new(&runtime, 1, drop_call);
        let client = connect(&runtime, core.internal(None)).await;
        let path = "/replication.OxiaCoordination/PushShardAssignments";
        let (response, _send) = start(&client, path, &[], &[]).await;
        let (_, (code, _, _)) = answer(response).await;
        assert_eq!(code, "14");
    });
}

#[test]
fn test_internal_replicate_rejects_wrong_instance_id() {
    simulate(|runtime| async move {
        let core = Core::new(&runtime, 1, drop_call);
        let client = connect(&runtime, core.internal(Some("cluster-a"))).await;
        // The client doesn't end its request: the router answers first
        let (response, _send) =
            start_open(&client, REPLICATE, &[("instance-id", "cluster-b")]).await;
        let (_, (code, _, _)) = answer(response).await;
        assert_eq!(code, "7");
    });
}

#[test]
fn test_internal_freeze_shard_get_leader_error() {
    simulate(|runtime| async move {
        let core = Core::new(&runtime, 1, drop_call);
        let client = connect(&runtime, core.internal(Some("cluster-a"))).await;
        let id = ("instance-id", "cluster-a");
        // FreezeShardRequest{Shard: 1, Term: 1}
        let (response, _send) = start(&client, FREEZE_SHARD, &[id], &[b"\x10\x01\x18\x01"]).await;
        let status = Status::from(ProtocolError::NodeIsNotLeader);
        assert_eq!(answer(response).await, expected(&[], &status));
    });
}

#[test]
fn test_public_rpc_server_get_notifications_not_leader() {
    simulate(|runtime| async move {
        let core = Core::new(&runtime, 1, drop_call);
        let client = connect(&runtime, core.public(false)).await;
        let path = "/io.oxia.proto.v1.OxiaClient/GetNotifications";
        let (response, _send) = start(&client, path, &[], &[b""]).await;
        let status = Status::from(ProtocolError::NodeIsNotLeader);
        assert_eq!(answer(response).await, expected(&[], &status));
    });
}

#[test]
fn test_public_rpc_server_sessions_not_leader() {
    simulate(|runtime| async move {
        let core = Core::new(&runtime, 1, drop_call);
        let client = connect(&runtime, core.public(false)).await;
        let status = Status::from(ProtocolError::NodeIsNotLeader);
        let calls: [(&str, &[u8]); 3] = [
            ("CreateSession", b""),
            // SessionHeartbeat{SessionId: 5}
            ("KeepAlive", b"\x10\x05"),
            ("CloseSession", b""),
        ];
        for (name, message) in calls {
            let path = format!("/io.oxia.proto.v1.OxiaClient/{name}");
            let (response, _send) = start(&client, &path, &[], &[message]).await;
            assert_eq!(answer(response).await, expected(&[], &status), "{name}");
        }
    });
}
