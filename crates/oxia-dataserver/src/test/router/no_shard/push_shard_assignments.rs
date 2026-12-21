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

use buffa::Message;
use oxia_proto::io::oxia::proto::v1::ShardAssignments;
use roble::sim::SimFs;

use super::fixtures::{
    ID, PUSH, Push, assignments, leaders, leading, not_decoded, ok, serve,
    serve_without_the_coordinator, settle,
};
use crate::router::service::tests::{
    answer, connect, expected, framed, simulate, start, start_open,
};

/// The server applies each message until the coordinator ends its request,
/// and answers with no message, as Go does.
#[test]
fn test_internal_push_shard_assignments_accepts_matching_instance_id() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 3);
        let client = connect(&runtime, cores[1].internal(Some("cluster-a"))).await;
        let [first, last] = ["server1", "server2"].map(|leader| leading(leader).encode_to_vec());
        let (response, _send) = start(&client, PUSH, &[ID], &[&first, &last]).await;
        assert_eq!(answer(response).await, expected(&[], &ok()));
        settle(&runtime).await;
        assert_eq!(leaders(&cores), ["server2"; 3]);
    });
}

/// Go's TestShardAssignmentDispatcher_Initialized,
/// TestShardAssignmentDispatcher_GetLeader, and
/// TestShardAssignmentDispatcher_HasAuthority, on each core.
#[test]
fn test_push_shard_assignments_reaches_every_core() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 3);
        let mut push = Push::start(&runtime, &cores[0]).await;
        for core in &cores {
            assert!(!core.state.assignments.initialized());
        }
        let leader = |leader: &str| Some(leader.as_bytes().to_vec());
        let allowed = ["server1:6648", "server1:6649", "bootstrap:6648"];
        let shards = [(0, "server1:6649"), (1, "server2:6649")];
        push.send(&ShardAssignments {
            allowed_authorities: allowed.map(|a| a.as_bytes().to_vec()).into(),
            ..assignments(&[("default", &shards)])
        })
        .await;
        for core in &cores {
            let assignments = &core.state.assignments;
            assert!(assignments.initialized());
            assert_eq!(assignments.leader(0), leader("server1:6649"));
            assert_eq!(assignments.leader(1), leader("server2:6649"));
            assert_eq!(assignments.leader(999), None);
            assert!(allowed.iter().all(|a| assignments.has_authority(a)));
            assert!(!assignments.has_authority("other:6648"));
        }

        // Update assignments - shard 1 moves to server3
        let shards = [(0, "server1:6649"), (1, "server3:6649")];
        push.send(&assignments(&[("default", &shards)])).await;
        for core in &cores {
            let assignments = &core.state.assignments;
            assert_eq!(assignments.leader(0), leader("server1:6649"));
            assert_eq!(assignments.leader(1), leader("server3:6649"));
        }
    });
}

/// A message that doesn't decode ends the call: the messages before it are
/// applied, and those after it are not. A request that the transport fails to
/// read, as its client resets it, ends the call too, with what came before it
/// applied.
#[test]
fn test_internal_push_shard_assignments_error() {
    simulate(|runtime| async move {
        let cores = serve(&runtime, &SimFs::new(), 2);
        let client = connect(&runtime, cores[0].internal(Some("cluster-a"))).await;
        let (response, mut send) = start_open(&client, PUSH, &[ID]).await;
        let before = framed(&[&leading("server1").encode_to_vec()]);
        let after = framed(&[&leading("server3").encode_to_vec()]);
        send.send_data([before, framed(&[b"\xff"]), after].concat().into(), true)
            .unwrap();
        assert_eq!(answer(response).await, not_decoded());
        settle(&runtime).await;
        assert_eq!(leaders(&cores), ["server1"; 2]);

        let (_response, mut send) = start_open(&client, PUSH, &[ID]).await;
        let before = framed(&[&leading("server2").encode_to_vec()]);
        send.send_data(before, false).unwrap();
        settle(&runtime).await;
        send.cancel();
        settle(&runtime).await;
        assert_eq!(leaders(&cores), ["server2"; 2]);
    });
}

/// The coordinator keeps its stream open: the close of the server ends it,
/// with `OK`, as it waits for a message, or for the control thread to apply
/// one. A push that comes later ends too, and changes nothing.
#[test]
fn test_push_shard_assignments_ends_when_the_server_closes() {
    simulate(|runtime| async move {
        let (cores, coordinator) = serve_without_the_coordinator(&runtime, 1);
        let idle = Push::start(&runtime, &cores[0]).await;
        let mut waiting = Push::start(&runtime, &cores[0]).await;
        waiting.send(&leading("server1")).await;
        cores[0].state.assignments.close();
        let mut later = Push::start(&runtime, &cores[0]).await;
        later.send(&leading("server2")).await;
        for push in [idle, waiting, later] {
            assert_eq!(answer(push.response).await, expected(&[], &ok()));
        }
        runtime.spawn(coordinator).detach();
        settle(&runtime).await;
        assert_eq!(leaders(&cores), ["server1"]);
    });
}

/// A coordinator that goes away before the control thread applies what it
/// pushed doesn't hold back the next one.
#[test]
fn test_push_shard_assignments_coordinator_gone() {
    simulate(|runtime| async move {
        let (cores, coordinator) = serve_without_the_coordinator(&runtime, 2);
        let mut gone = Push::start(&runtime, &cores[0]).await;
        gone.send(&leading("server1")).await;
        gone.send.cancel();
        settle(&runtime).await;
        runtime.spawn(coordinator).detach();
        settle(&runtime).await;
        assert_eq!(leaders(&cores), ["server1"; 2]);
        let mut next = Push::start(&runtime, &cores[1]).await;
        next.send(&leading("server2")).await;
        assert_eq!(leaders(&cores), ["server2"; 2]);
    });
}
