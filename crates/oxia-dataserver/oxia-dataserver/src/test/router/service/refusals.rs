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

use oxia_error::{Code, ProtocolError, Status};

use super::fixtures::{
    Core, FREEZE_SHARD, GET_INFO, GET_STATUS, NEW_TERM, REPLICATE, WRITE, answer, connect,
    drop_call, expected, simulate, start, start_open,
};
use crate::router::service::crosses_to_control;

#[test]
fn test_internal_get_info_rejected_while_uninitialized() {
    simulate(|runtime| async move {
        let core = Core::new(&runtime, 1, drop_call);
        let client = connect(&runtime, core.control(None)).await;
        let (response, _send) = start(&client, GET_INFO, &[], &[b""]).await;
        let (_, (code, _, _)) = answer(response).await;
        assert_eq!(code, "14");
    });
}

#[test]
fn test_internal_protected_rpc_rejected_while_uninitialized() {
    simulate(|runtime| async move {
        let core = Core::new(&runtime, 1, drop_call);
        let client = connect(&runtime, core.control(None)).await;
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

/// The calls of the coordinator for no shard cross to the control thread; the
/// others, the health service's and the calls for a shard, stay on the core
/// that accepted them.
#[test]
fn test_crosses_to_control() {
    let crossing = [
        "/replication.OxiaCoordination/Handshake",
        "/replication.OxiaCoordination/PushShardAssignments",
        GET_INFO,
    ];
    let staying = [
        NEW_TERM,
        GET_STATUS,
        REPLICATE,
        "/grpc.health.v1.Health/Check",
        WRITE,
        "/replication.OxiaCoordination/Unknown",
        "",
    ];
    assert!(crossing.into_iter().all(crosses_to_control));
    assert!(!staying.into_iter().any(crosses_to_control));
}

/// A call of the control plane that reaches a core, which no server routes
/// there, ends with `Unavailable`.
#[test]
fn test_internal_router_refuses_the_calls_of_the_control_plane() {
    simulate(|runtime| async move {
        let core = Core::new(&runtime, 1, drop_call);
        let client = connect(&runtime, core.internal(Some("cluster-a"))).await;
        let id = ("instance-id", "cluster-a");
        let (response, _send) = start(&client, GET_INFO, &[id], &[b""]).await;
        let message = "oxia: GetInfo is served by the control plane";
        let status = Status::new(Code::Unavailable, message);
        assert_eq!(answer(response).await, expected(&[], &status));
    });
}

/// A call for a shard that reaches the control thread, which no server routes
/// there, ends with `Unavailable`.
#[test]
fn test_control_router_refuses_the_calls_of_a_shard() {
    simulate(|runtime| async move {
        let core = Core::new(&runtime, 1, drop_call);
        let client = connect(&runtime, core.control(Some("cluster-a"))).await;
        let id = ("instance-id", "cluster-a");
        // GetStatusRequest{Shard: 1}
        let (response, _send) = start(&client, GET_STATUS, &[id], &[b"\x08\x01"]).await;
        let message = "oxia: GetStatus is served by the data plane";
        let status = Status::new(Code::Unavailable, message);
        assert_eq!(answer(response).await, expected(&[], &status));
    });
}

/// The control thread refuses a call that it can't read as a core does: an
/// unknown method, and a unary call that ends without its request.
#[test]
fn test_control_router_refuses_as_a_core_does() {
    simulate(|runtime| async move {
        let core = Core::new(&runtime, 1, drop_call);
        let internal = connect(&runtime, core.internal(Some("cluster-a"))).await;
        let control = connect(&runtime, core.control(Some("cluster-a"))).await;
        let id = ("instance-id", "cluster-a");
        let unknown = "/replication.OxiaCoordination/Unknown";
        for (path, messages) in [(unknown, &[&b""[..]][..]), (GET_INFO, &[][..])] {
            let (response, _send) = start(&internal, path, &[id], messages).await;
            let from_a_core = answer(response).await;
            let (response, _send) = start(&control, path, &[id], messages).await;
            let from_control = answer(response).await;
            assert_ne!(from_control.1.0, "0", "{path}");
            assert_eq!(from_control, from_a_core, "{path}");
        }
    });
}
