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

//! The clients that take no more of what they read as their shard closes its database: nothing
//! runs their calls, and the shard ends the reads. Not in the Go tests, where it waits for them.

use std::rc::Rc;
use std::time::Duration;

use buffa::Message;
use bytes::Bytes;
use oxia_db::kvstore::tests::{FaultFs, TempDir};
use oxia_db::tests::{get_value, poll_now, put, puts};
use oxia_error::{ProtocolError, Status};
use oxia_key::compare::Encoder;
use oxia_proto::DEFAULT_NAMESPACE;
use oxia_proto::io::oxia::proto::v1::{
    ListRequest, ListResponse, NotificationsRequest, RangeScanRequest, ReadRequest,
};
use oxia_proto::replication::SnapshotChunk;
use oxia_rt::spawn;
use oxia_shard::LocalClient;
use oxia_shard::error::ShardError;
use oxia_shard::provider::GrpcReplicationProvider;
use oxia_shard::tests::{new_director, simulate};
use oxia_shard::{
    Director, Leadership, NewTermConfig, Role, Shard, ShardControl, ShardDirector, ShardHandle,
    ShardReplication,
};

use super::fixtures::{SHARD, handlers, lead, many_keys, message, next_reply, stream_of};
use crate::assignments::SlotAssignments;
use crate::data::service::client::{Handlers, MAX_TOTAL_READ_VALUE_SIZE};
use crate::stream::ReplyStream;

type DiskDirector = Director<FaultFs, GrpcReplicationProvider>;
type DiskShard = ShardHandle<FaultFs, GrpcReplicationProvider>;

/// Why a shard closes its database.
#[derive(Clone, Copy, Debug)]
enum Close {
    /// The snapshot of another leader takes its place.
    Snapshot,
    /// A new term sorts its keys in another way.
    Conversion,
    Deletion,
    Shutdown,
}

const CLOSES: [Close; 4] = [
    Close::Snapshot,
    Close::Conversion,
    Close::Deletion,
    Close::Shutdown,
];

impl Close {
    /// Has `led`, which leads `term`, close its database. No call holds it up.
    async fn close(self, led: &DiskShard, term: i64) {
        let closed = oxia_rt::timeout(Duration::from_secs(10), self.run(led, term));
        closed.await.expect("a call holds it up").unwrap();
    }

    async fn run(self, led: &DiskShard, term: i64) -> Result<(), ShardError> {
        match self {
            Close::Snapshot => {
                let chunks = snapshot_of(led, term).await;
                let (client, requests, replies) = LocalClient::open(chunks.len() + 1);
                for chunk in chunks {
                    client.send(chunk).await;
                }
                client.finish().await;
                let installed =
                    led.install_snapshot(DEFAULT_NAMESPACE, term, None, requests, replies);
                installed.await
            }
            Close::Conversion => {
                let config = NewTermConfig {
                    key_sorting: Some(Encoder::Natural),
                    notifications_enabled: true,
                    ..NewTermConfig::default()
                };
                let fenced = led.new_term(DEFAULT_NAMESPACE, Some(term + 1), Some(config));
                fenced.await.map(drop)
            }
            Close::Deletion => led.delete(DEFAULT_NAMESPACE, term).await,
            Close::Shutdown => led.close().await,
        }
    }
}

/// The chunks of a snapshot of the database of `led`, as a leader of `term` sends them.
async fn snapshot_of(led: &DiskShard, term: i64) -> Vec<Bytes> {
    let mut snapshot = led.snapshot().await;
    let mut chunks = Vec::new();
    while let Some(chunk) = snapshot.next().await.unwrap() {
        let chunk = SnapshotChunk {
            term,
            name: chunk.name().into(),
            chunk_index: chunk.index(),
            chunk_count: chunk.total_count(),
            content: chunk.into_content(),
            ..SnapshotChunk::default()
        };
        chunks.push(message(&chunk));
    }
    snapshot.close().await.unwrap();
    chunks
}

/// Has the shard of `director` lead `term` alone, with its keys sorted hierarchically.
async fn lead_on_disk(director: &DiskDirector, term: i64) -> Rc<DiskShard> {
    let led = director.get_or_create(SHARD).unwrap();
    let config = NewTermConfig {
        key_sorting: Some(Encoder::Hierarchical),
        notifications_enabled: true,
        ..NewTermConfig::default()
    };
    let fenced = led
        .new_term(DEFAULT_NAMESPACE, Some(term), Some(config))
        .await;
    fenced.unwrap();
    let leadership = Leadership {
        term,
        replication_factor: 1,
        ..Leadership::default()
    };
    let leading = led.become_leader(DEFAULT_NAMESPACE, leadership);
    leading.await.unwrap();
    led
}

/// Runs `test` on the leader of term 1 of a shard whose files are on disk, where a directory takes
/// the place of another, with more in it than a reply of each call takes. `is_cold` has it lead
/// term 2 on a new director: each read then waits for the disk.
async fn on_disk(
    is_cold: bool,
    test: impl AsyncFnOnce(Rc<Handlers<DiskDirector>>, Rc<DiskShard>, i64),
) {
    let dir = TempDir::new("stalled");
    let _logged = oxia_db::tests::log_to_nowhere();
    let open = || {
        let wal_dir = dir.0.join("wal");
        new_director(FaultFs::default(), &dir.0, &wal_dir)
    };
    let mut director = open();
    let mut term = 1;
    let mut led = lead_on_disk(&director, term).await;
    let keys = many_keys().into_iter().map(|key| put(key, "v")).collect();
    let large = vec![b'x'; MAX_TOTAL_READ_VALUE_SIZE];
    for records in [keys, vec![put("x", &large)], vec![put("y", &large)]] {
        led.write_and_wait(puts(records)).await.unwrap();
    }
    if is_cold {
        director.close().await;
        director = open();
        term = 2;
        led = lead_on_disk(&director, term).await;
    }
    let handlers = Rc::new(Handlers {
        director: Rc::clone(&director),
        assignments: Rc::new(SlotAssignments::new()),
    });
    test(handlers, led, term).await;
    director.close().await;
}

/// The calls that read more than one reply takes.
fn long_reads() -> [(&'static str, Bytes); 4] {
    let shard = Some(SHARD);
    let read = ReadRequest {
        shard,
        gets: ["x", "y"].map(get_value).to_vec(),
        ..ReadRequest::default()
    };
    let list = ListRequest {
        shard,
        start_inclusive: "a".into(),
        end_exclusive: "b".into(),
        ..ListRequest::default()
    };
    let range_scan = RangeScanRequest {
        shard,
        start_inclusive: "a".into(),
        end_exclusive: "b".into(),
        ..RangeScanRequest::default()
    };
    let notifications = NotificationsRequest {
        shard: SHARD,
        start_offset_exclusive: Some(-1),
        ..NotificationsRequest::default()
    };
    [
        ("Read", message(&read)),
        ("List", message(&list)),
        ("RangeScan", message(&range_scan)),
        ("GetNotifications", message(&notifications)),
    ]
}

fn check_unavailable(method: &str, status: &Status) {
    let error = ProtocolError::from_status(status);
    assert_eq!(error, Some(ProtocolError::ResourceUnavailable), "{method}");
}

/// Checks that `stream` ends with nothing more, but for the status that has the client try again.
async fn check_ended(method: &str, stream: &mut ReplyStream) {
    let Some(Err(status)) = next_reply(stream).await else {
        panic!("{method} goes on");
    };
    check_unavailable(method, &status);
    assert!(next_reply(stream).await.is_none(), "{method}");
}

/// A shard that has to close its database, for whichever reason, ends the reads of the calls. Their
/// clients took one reply, and take no more: nothing runs the calls, which wait in their `send`.
#[compio::test]
async fn test_public_rpc_server_a_client_that_stops_reading_does_not_hold_up_its_shard() {
    for (close, is_cold) in CLOSES.into_iter().flat_map(|c| [(c, false), (c, true)]) {
        on_disk(is_cold, async |handlers, led, term| {
            let mut stalled = Vec::new();
            for (method, request) in long_reads() {
                let mut stream = stream_of(&handlers, method, request).await;
                let first = next_reply(&mut stream).await;
                assert!(matches!(first, Some(Ok(_))), "{method}");
                let debug = format!("{stream:?}");
                assert!(debug.contains("running: true"), "{method}: {debug}");
                stalled.push((method, stream));
            }

            close.close(&led, term).await;
            for (method, mut stream) in stalled {
                check_ended(method, &mut stream).await;
            }
        })
        .await;
    }
}

/// A read that waits for the disk as the shard closes its database holds it up no longer than the
/// disk does. The transport runs its call, as the client waits for a reply: it gets all of them, if
/// the call has the time, or hears that it may try again.
#[compio::test]
async fn test_public_rpc_server_a_read_that_waits_for_the_disk_ends_with_the_database() {
    for close in CLOSES {
        on_disk(true, async |handlers, led, term| {
            let mut waiting: Vec<_> = Vec::new();
            // The first notification comes without the disk
            for (method, request) in long_reads().into_iter().take(3) {
                let mut stream = stream_of(&handlers, method, request).await;
                assert!(poll_now(next_reply(&mut stream)).is_pending(), "{method}");
                waiting.push(spawn(async move {
                    let mut replies = 0;
                    loop {
                        match next_reply(&mut stream).await {
                            Some(Ok(_)) => replies += 1,
                            ended => break (method, replies, ended),
                        }
                    }
                }));
            }
            close.close(&led, term).await;
            for call in waiting {
                let (method, replies, ended) = call.await.unwrap();
                match ended {
                    Some(status) => check_unavailable(method, &status.unwrap_err()),
                    None => assert!(replies > 1, "{method}: {replies}"),
                }
            }
        })
        .await;
    }
}

/// A read goes on while its shard only changes its role: the client takes it all, though the shard
/// follows another leader since.
#[compio::test]
async fn test_public_rpc_server_a_read_goes_on_across_a_change_of_role() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let keys = many_keys();
        let records = keys.iter().map(|key| put(key, "v")).collect();
        led.write_and_wait(puts(records)).await.unwrap();
        let handlers = handlers(&env, SlotAssignments::new());
        let (_, list) = &long_reads()[1];
        let mut stream = stream_of(&handlers, "List", list.clone()).await;
        let mut replies = vec![next_reply(&mut stream).await.unwrap().unwrap()];

        led.new_term(DEFAULT_NAMESPACE, Some(2), None)
            .await
            .unwrap();
        led.truncate(DEFAULT_NAMESPACE, 2, 0).await.unwrap();
        assert!(env.director.get(SHARD, Some(Role::Follower)).is_ok());
        while let Some(reply) = next_reply(&mut stream).await {
            replies.push(reply.unwrap());
        }
        let listed = replies.iter().flat_map(|reply| {
            let response = ListResponse::decode_from_slice(reply).unwrap();
            response.keys
        });
        assert!(listed.eq(keys));
        led.close().await.unwrap();
    })
    .await;
}
