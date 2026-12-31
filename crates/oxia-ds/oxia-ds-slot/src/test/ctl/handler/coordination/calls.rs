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

//! `Handshake`, `GetInfo` and `PushShardAssignments`, from a client to the ctl
//! slot, and what its service does with a call that ends too soon.

use std::path::Path;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use buffa::Message;
use bytes::Bytes;
use grpc_compio::BoxError;
use grpc_compio::server::{Slot, SlotContext};
use http::HeaderMap;
use oxia_async::{CancellationToken, watch};
use oxia_ds_config::Config;
use oxia_ds_shard::transport::GrpcReplicationProvider;
use oxia_ds_shard::{Director, LeaderCount};
use oxia_error::{Code, ProtocolError, Status};
use oxia_proto::io::oxia::proto::v1::ShardAssignments;
use oxia_proto::services::replication::oxia_coordination_server::OxiaCoordinationServer;
use roble::sim::SimFs;

use super::super::CtlService;
use super::test_server::{CtlLogs, run};
use crate::CtlSlot;
use crate::ctl::manifest::{Binding, Manifest};
use crate::error::SlotError;
use crate::tests::fixtures::{leading, no_routes, run_alone};
use crate::tests::local::LocalServer;
use crate::tests::server::{GET_INFO, HANDSHAKE};

/// The features that the server announces, as their encoding lists them.
const FEATURES: [u8; 13] = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13];

/// The status of an answer to a handshake, as its encoding has it.
const BOUND: u8 = 1;
const ALREADY_BOUND: u8 = 2;
const MISMATCH: u8 = 3;

/// The answer to a handshake with the `status`, as Go encodes it.
fn shaken(status: u8) -> Bytes {
    [&[0x08, status, 0x12, 13][..], &FEATURES].concat().into()
}

/// Checks that `answer` is the status `expected`, details included.
#[track_caller]
fn assert_refused(answer: Result<Bytes, Status>, expected: &Status) {
    let status = answer.unwrap_err();
    let parts = |status: &Status| {
        let (code, message) = (status.code(), status.message().to_owned());
        (code, message, Bytes::copy_from_slice(status.details()))
    };
    assert_eq!(parts(&status), parts(expected));
}

/// The status of a call whose message is `\xff`.
fn not_decoded() -> Status {
    Status::internal("error decoding the request message: unexpected end of buffer")
}

/// The first handshake binds the server, and the instance stays.
#[compio::test]
async fn test_handshake() {
    if run_alone(module_path!(), "test_handshake") {
        return;
    }
    let captured = CtlLogs::capture();
    run(|server| async move {
        let ctl = server.start_ctl().await;
        assert_eq!(server.shake("cluster-a").await.unwrap(), shaken(BOUND));
        let again = server.shake("cluster-a").await;
        assert_eq!(again.unwrap(), shaken(ALREADY_BOUND));
        // Another instance
        for _ in 0..2 {
            let other = server.shake("cluster-b").await;
            assert_eq!(other.unwrap(), shaken(MISMATCH));
        }
        let again = server.shake("cluster-a").await;
        assert_eq!(again.unwrap(), shaken(ALREADY_BOUND));
        let logs = captured.lines();
        let expected = "INFO Received Handshake request peer=127.0.0.1 instance_id=cluster-a";
        assert_eq!(logs[0], expected);
        assert_eq!(logs.len(), 5, "{logs:?}");
        server.stop().await;
        ctl.shutdown();
        ctl.await.unwrap();
    })
    .await;
}

/// An id that isn't UTF-8 is refused too, which Go takes. None of these binds
/// the server.
#[compio::test]
async fn test_handshake_refuses_an_invalid_id() {
    if run_alone(module_path!(), "test_handshake_refuses_an_invalid_id") {
        return;
    }
    let captured = CtlLogs::capture();
    run(|server| async move {
        let _ctl = server.start_ctl().await;
        for (message, error) in [
            (
                &b""[..],
                Status::invalid_argument("instance id must not be empty"),
            ),
            // HandshakeRequest{InstanceId: "\xff"}
            (
                b"\x0a\x01\xff",
                Status::invalid_argument("instance id must be UTF-8"),
            ),
            (b"\xff", not_decoded()),
        ] {
            assert_refused(server.call("Handshake", message).await, &error);
        }
        let logs = captured.lines();
        assert_eq!(
            logs,
            [
                "INFO Received Handshake request peer=127.0.0.1 instance_id=",
                r"INFO Received Handshake request peer=127.0.0.1 instance_id=\xff",
            ]
        );
        assert_eq!(server.shake("cluster-a").await.unwrap(), shaken(BOUND));
        server.stop().await;
    })
    .await;
}

/// The write of the `MANIFEST` fails: the server isn't bound, and the next
/// handshake binds it.
#[compio::test]
async fn test_handshake_fails_to_write_the_manifest() {
    if run_alone(module_path!(), "test_handshake_fails_to_write_the_manifest") {
        return;
    }
    let captured = CtlLogs::capture();
    run(|server| async move {
        let _ctl = server.start_ctl().await;
        let dir = server.database_dir();
        // In the place of the file that the write goes through
        let in_the_way = dir.join(".MANIFEST.tmp");
        std::fs::create_dir(&in_the_way).unwrap();
        let status = server.shake("cluster-a").await.unwrap_err();
        assert_eq!(status.code(), Code::Unknown);
        let failed = format!("failed to write {}: ", dir.join("MANIFEST").display());
        assert!(status.message().starts_with(&failed), "{status:?}");
        std::fs::remove_dir(&in_the_way).unwrap();
        assert!(status.details().is_empty());
        let logs = captured.lines();
        let logged = format!("WARN Failed to bind instance id peer=127.0.0.1 error={failed}");
        assert!(logs[1].starts_with(&logged), "{logs:?}");
        assert_eq!(server.shake("cluster-b").await.unwrap(), shaken(BOUND));
        server.stop().await;
    })
    .await;
}

/// The bytes are those of Go's server.
#[compio::test]
async fn test_get_info() {
    if run_alone(module_path!(), "test_get_info") {
        return;
    }
    let captured = CtlLogs::capture();
    run(|server| async move {
        let _ctl = server.start_ctl().await;
        server.shake("cluster-a").await.unwrap();
        let response = server.call("GetInfo", &b""[..]).await;
        assert_eq!(response.unwrap(), [&b"\x0a\x0d"[..], &FEATURES].concat());
        assert_refused(server.call("GetInfo", &b"\xff"[..]).await, &not_decoded());
        assert_eq!(
            captured.lines()[1..],
            ["INFO Received GetInfo request peer=127.0.0.1"]
        );
        server.stop().await;
    })
    .await;
}

/// The slot applies each version, until the coordinator ends its stream.
#[compio::test]
async fn test_push_shard_assignments() {
    if run_alone(module_path!(), "test_push_shard_assignments") {
        return;
    }
    let captured = CtlLogs::capture();
    run(|mut server| async move {
        let _ctl = server.start_ctl().await;
        server.shake("cluster-a").await.unwrap();
        let push = server.push();
        for leader in ["server1", "server2"] {
            push.send_leader(leader);
            assert!(server.wait_for_leader(leader).await.is_empty());
        }
        push.send_leader("server3");
        assert_eq!(push.finish().await.unwrap(), "");
        assert!(server.wait_for_leader("server3").await.is_empty());
        assert_eq!(
            captured.lines()[1..],
            ["INFO Received shard assignment request from coordinator peer=127.0.0.1"]
        );
        server.stop().await;
    })
    .await;
}

/// A message that doesn't decode ends the call: the messages before it are
/// applied, and those after it are not. A coordinator that goes away ends its
/// call too, without a warning, and doesn't hold back the next one. A newer stream ends one with a warning.
#[compio::test]
async fn test_push_shard_assignments_error() {
    if run_alone(module_path!(), "test_push_shard_assignments_error") {
        return;
    }
    let captured = CtlLogs::capture();
    run(|mut server| async move {
        let _ctl = server.start_ctl().await;
        server.shake("cluster-a").await.unwrap();
        let push = server.push();
        push.send_leader("server1");
        push.send(&b"\xff"[..]);
        push.send_leader("server2");
        assert_refused(push.answer().await, &not_decoded());
        assert!(server.wait_for_leader("server1").await.is_empty());
        let logs = captured.lines();
        let warning = "WARN Failed to provide shards assignments updates peer=127.0.0.1 error=status Internal \
                       (internal error): error decoding the request message: \
                       unexpected end of buffer";
        assert_eq!(logs[2..], [warning]);

        let gone = server.push();
        gone.send_leader("server3");
        assert!(server.wait_for_leader("server3").await.is_empty());
        drop(gone);
        // The server hears of that first, as it takes the calls of a connection in their order
        for _ in 0..2 {
            server.call("GetInfo", &b""[..]).await.unwrap();
        }
        let next = server.push();
        next.send_leader("server4");
        assert!(server.wait_for_leader("server4").await.is_empty());
        let newest = server.push();
        next.answer().await.unwrap_err();
        assert_eq!(newest.finish().await.unwrap(), "");
        let mut warnings = captured.lines();
        warnings.retain(|line| line.starts_with("WARN"));
        assert_eq!(warnings.len(), 2, "{warnings:?}");
        assert!(warnings[1].contains("a newer stream"), "{warnings:?}");
        server.stop().await;
    })
    .await;
}

/// oxia#2658: the newest stream counts, and the one before ends at once, though it sends nothing: a coordinator that was
/// replaced, and goes on late, doesn't overwrite the assignments of the one that leads. If it opens another stream, it
/// ends the one of the leader, who then opens one too, and sends its own again.
#[compio::test]
async fn test_push_shard_assignments_takes_the_newest_stream() {
    run(|mut server| async move {
        let _ctl = server.start_ctl().await;
        server.shake("cluster-a").await.unwrap();
        let replaced = Status::aborted("a newer stream pushes the assignments");
        let mut leading = server.push();
        leading.send_leader("server1");
        server.wait_for_leader("server1").await;
        for turn in 0..20 {
            let next = server.push();
            next.send_leader(&format!("next-{turn}"));
            // Its last version comes before the other stream, or never
            let late = format!("late-{turn}");
            leading.send_leader(&late);
            let ended = oxia_rt::timeout(Duration::from_secs(10), leading.answer()).await;
            assert_refused(ended.expect("the stream before goes on"), &replaced);
            let before = server.wait_for_leader(&format!("next-{turn}")).await;
            assert!(before.iter().all(|leader| *leader == late), "{before:?}");
            leading = next;
        }
        leading.send_leader("server2");
        assert_eq!(server.wait_for_leader("server2").await, [""; 0]);
        assert_eq!(leading.finish().await.unwrap(), "");
        server.stop().await;
    })
    .await;
}

/// A stream that is refused, as it names another instance, ends nobody's.
#[compio::test]
async fn test_push_shard_assignments_refused_ends_no_other() {
    run(|mut server| async move {
        let _ctl = server.start_ctl().await;
        server.shake("cluster-a").await.unwrap();
        let leading = server.push();
        leading.send_leader("server1");
        server.wait_for_leader("server1").await;
        let refused = server.push_of("cluster-b").answer().await.unwrap_err();
        assert_eq!(refused.code(), Code::PermissionDenied, "{refused}");
        leading.send_leader("server2");
        assert_eq!(server.wait_for_leader("server2").await, [""; 0]);
        assert_eq!(leading.finish().await.unwrap(), "");
        server.stop().await;
    })
    .await;
}

/// The coordinator keeps its stream open: the close of the server ends it, with
/// `OK`, as it waits for a message. The ctl slot then takes no change, though it still runs.
#[compio::test]
async fn test_push_shard_assignments_ends_when_the_server_closes() {
    run(|mut server| async move {
        let _ctl = server.start_ctl().await;
        server.shake("cluster-a").await.unwrap();
        let push = server.push();
        push.send_leader("server1");
        server.wait_for_leader("server1").await;
        server.ctx.cancel();
        assert_eq!(push.answer().await.unwrap(), "");
        let closing = ProtocolError::ResourceUnavailable.into();
        assert_refused(server.shake("cluster-a").await, &closing);
        server.call("GetInfo", &b""[..]).await.unwrap();
        server.stop().await;
    })
    .await;
}

/// A version of the assignments is as large as a cluster needs.
#[compio::test]
async fn test_push_shard_assignments_takes_a_large_message() {
    run(|mut server| async move {
        let _ctl = server.start_ctl().await;
        server.shake("cluster-a").await.unwrap();
        let push = server.push();
        let large = ShardAssignments {
            allowed_authorities: vec![vec![b'a'; 8 * 1024 * 1024]],
            ..leading("server1")
        };
        push.send(large.encode_to_bytes());
        assert!(server.wait_for_leader("server1").await.is_empty());
        assert_eq!(push.finish().await.unwrap(), "");
        server.stop().await;
    })
    .await;
}

/// A call that comes before the ctl slot serves waits for it, a second at most.
#[compio::test]
async fn test_calls_wait_for_the_ctl_slot() {
    run(|server| async move {
        let late = server.shake("cluster-a").await.unwrap_err();
        assert_eq!(late.code(), Code::Unavailable, "{late}");
        let _ctl = {
            let mut early = pin!(server.shake("cluster-a"));
            let waited = oxia_rt::timeout(Duration::from_millis(100), early.as_mut()).await;
            waited.unwrap_err();
            let ctl = server.start_ctl().await;
            assert_eq!(early.await.unwrap(), shaken(BOUND));
            ctl
        };
        server.stop().await;
    })
    .await;
}

/// A ctl slot that has stopped, which only a failure has it do before the data slots.
#[compio::test]
async fn test_calls_once_the_ctl_slot_has_stopped() {
    run(|server| async move {
        let ctl = server.start_ctl().await;
        ctl.shutdown();
        ctl.await.unwrap();
        for method in ["Handshake", "GetInfo"] {
            let refused = server.call(method, &b""[..]).await.unwrap_err();
            assert_eq!(refused.code(), Code::Unavailable, "{refused}");
        }
        server.stop().await;
    })
    .await;
}

/// The calls of a shard are the data slots'.
#[compio::test]
async fn test_calls_of_a_shard_are_not_implemented() {
    run(|server| async move {
        let _ctl = server.start_ctl().await;
        server.shake("cluster-a").await.unwrap();
        for method in ["NewTerm", "GetStatus", "Unknown"] {
            let refused = server.call(method, &b""[..]).await.unwrap_err();
            assert_eq!(refused.code(), Code::Unimplemented, "{method}: {refused}");
        }
        server.stop().await;
    })
    .await;
}

/// A ctl slot whose `MANIFEST` is on a disk that can wait.
type SimCtl = CtlSlot<Director<SimFs, GrpcReplicationProvider>>;

/// Two coordinators that bind the server to an instance of their own at once: the write of the
/// `MANIFEST` of the first waits for the disk as the second comes.
#[compio::test]
async fn test_handshakes_bind_the_server_one_at_a_time() {
    let fs = SimFs::new();
    let manifest = Manifest::open(fs.clone(), Path::new("db")).await.unwrap();
    fs.pause_at(1);
    let (ctx, config) = (CancellationToken::new(), Config::default().into());
    let leaders = Arc::new([LeaderCount::default()]);
    let slot = SimCtl::new(ctx, &config, leaders, Some(manifest), watch().0);
    let (first, second) = tokio::join!(slot.bind("cluster-a"), slot.bind("cluster-b"));
    assert_eq!(first.unwrap(), Binding::Bound);
    let refused = second.unwrap_err();
    assert!(
        matches!(refused, SlotError::InstanceIdMismatch { .. }),
        "{refused}"
    );
}

/// A coordinator that goes away doesn't cut the write of the `MANIFEST`: the server is bound.
#[compio::test]
async fn test_handshake_binds_the_server_once_its_coordinator_is_gone() {
    let (assignments, _latest) = watch();
    let ctl = Slot::new("ctl")
        .mailbox(move |_: SlotContext| async move {
            let fs = SimFs::new();
            let manifest = Manifest::open(fs.clone(), Path::new("db")).await?;
            fs.pause_at(1);
            let (ctx, config) = (CancellationToken::new(), Config::default().into());
            let leaders = Arc::new([LeaderCount::default()]);
            let slot = SimCtl::new(ctx, &config, leaders, Some(manifest), assignments);
            Ok::<_, BoxError>(slot)
        })
        .add_server(|slot_ctx: SlotContext<SimCtl>| async move {
            let service = OxiaCoordinationServer::new(CtlService::new(slot_ctx.clone())).shielded();
            let server = LocalServer::start(|mut server| server.add_service(service)).await;
            let client = server.client();
            // Of another handshake, until the coordinator is gone
            let binding = slot_ctx.local().binding.lock().await;
            let call = async |path: &str, message: &'static [u8]| {
                let headers = HeaderMap::new();
                client.invoke(path, message.into(), headers, None).await
            };
            tokio::select! {
                biased;
                shaken = call(HANDSHAKE, b"\x0a\x09cluster-a") => panic!("it doesn't wait: {shaken:?}"),
                // The server takes the calls of a connection in their order
                answer = call(GET_INFO, b"") => drop(answer.unwrap()),
            }
            call(GET_INFO, b"").await.unwrap();
            drop(binding);
            let refused = slot_ctx.local().bind("cluster-b").await.unwrap_err();
            assert!(
                matches!(refused, SlotError::InstanceIdMismatch { .. }),
                "{refused}"
            );
            no_routes()
        })
        .serve();
    ctl.ready().await.unwrap();
    ctl.shutdown();
    ctl.await.unwrap();
}
