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

//! Scenarios of the close of a data server (docs/rust/5-testing.md §5): its shards
//! close first, however long that takes, and then its ports, which give the calls
//! left a moment to end.

#![cfg(compio_sim)]

use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use buffa::Message;
use bytes::Bytes;
use compio_sim::fs::{DiskOp, OpFilter};
use http::HeaderMap;
use oxia_error::{Code, ProtocolError, Status};
use oxia_integration::{
    Client, Cluster, Coordinator, DATABASE_DIR, History, SHARD, check_history, join, scenario,
    wait_until,
};
use oxia_proto::io::oxia::proto::v1::ReadRequest;
use oxia_rpc::client::{Client as Connection, build_endpoint};

const CORES: NonZeroUsize = NonZeroUsize::new(2).expect("2 is not 0");

/// How long the ports give the calls left, as `port.rs` has it.
const GRACE: Duration = Duration::from_secs(5);

/// How long the disk holds the flush of a database that closes: longer than both
/// ports give their calls.
const HELD_FLUSH: Duration = Duration::from_secs(15);

/// The records of a MiB that a client scans: two fill a message of the leader.
const SCANNED: usize = 10;

/// The disk holds the flush of the database that the close of the server makes: the
/// server still answers on its port, and has the client try again elsewhere. The grace
/// of the ports is for the calls that are left once the shards are closed.
#[test]
fn test_close_closes_the_shards_before_the_ports() {
    scenario(
        "test_close_closes_the_shards_before_the_ports",
        |_| async move {
            let cluster = Cluster::new(1, CORES);
            let (coordinator, client) = (Coordinator::new(&cluster), Client::new(&cluster));
            let mut history = History::new();
            cluster.start_all().await.expect("the server starts");
            let leader = coordinator.elect_and_add_followers().await;
            let written = client.write(leader, "k", b"v").await;
            history.record("k", b"v", &written);

            let disk = cluster.disk(leader);
            let writes = OpFilter::any().under(DATABASE_DIR);
            let writes = writes.kinds([DiskOp::Write]);
            let before = disk.ops(&writes);
            disk.pause_at(1, HELD_FLUSH, writes.clone());
            let start = Instant::now();
            let closing = async {
                cluster.close(leader).await;
                start.elapsed()
            };
            let calling = async {
                let flushes = async || disk.ops(&writes) > before;
                wait_until(GRACE, "the flush of the close", flushes).await?;
                while start.elapsed() < HELD_FLUSH - GRACE {
                    let refused = read_nothing(&cluster.public_address(leader)).await;
                    let error = refused.as_ref().err().and_then(ProtocolError::from_status);
                    if error != Some(ProtocolError::ResourceUnavailable) {
                        let after = start.elapsed();
                        return Err(format!("a read {after:?} into the close gives {refused:?}"));
                    }
                    oxia_rt::sleep(GRACE / 2).await;
                }
                Ok(())
            };
            let (closed, called) = join(closing, calling).await;
            let mut failures = Vec::from_iter(called.err());
            if closed < HELD_FLUSH {
                failures.push(format!("the server closes in {closed:?}, before its shard"));
            }
            let started = cluster.start(leader).await;
            started.expect("the server starts again");
            let leader = coordinator.elect_and_add_followers().await;
            failures.extend(check_history(&client, &history, leader).await);
            failures
        },
    );
}

/// A client stops reading a scan as the server closes. If it reads on while the ports
/// wait, it gets what the server sent, and hears that it may try again. Otherwise the
/// port cuts the call, and the server closes all the same. The internal port answers
/// until the public one, which waits for the call, has stopped.
#[test]
fn test_close_gives_the_clients_a_moment_to_read_on() {
    scenario(
        "test_close_gives_the_clients_a_moment_to_read_on",
        |_| async move {
            let mut failures = Vec::new();
            for reads_on in [true, false] {
                let cluster = Cluster::new(1, CORES);
                let (coordinator, client) = (Coordinator::new(&cluster), Client::new(&cluster));
                cluster.start_all().await.expect("the server starts");
                let leader = coordinator.elect_and_add_followers().await;
                let value = vec![b's'; 1024 * 1024];
                for n in 0..SCANNED {
                    let written = client.write(leader, &format!("scanned-{n}"), &value).await;
                    written.expect("the leader takes the write");
                }
                let scan = client.stall_scan(leader).await;
                let scan = scan.expect("the leader takes the scan");
                oxia_rt::sleep(Duration::from_secs(1)).await;

                let start = Instant::now();
                let closing = async {
                    let closed = oxia_rt::timeout(3 * GRACE, cluster.close(leader)).await;
                    closed.map(|()| start.elapsed())
                };
                let asking = async {
                    oxia_rt::sleep(GRACE / 4).await;
                    read_nothing(&cluster.internal_address(leader)).await
                };
                let reading = async {
                    let waits = if reads_on { GRACE / 2 } else { 4 * GRACE };
                    oxia_rt::sleep(waits).await;
                    scan.read_on().await
                };
                let (closed, (internal, read)) = join(closing, join(asking, reading)).await;
                // It serves no such call, and says so
                if !matches!(&internal, Err(status) if status.code() == Code::Unimplemented) {
                    failures.push(format!("the internal port gives {internal:?}"));
                }
                let ended = match &read {
                    Err(status) if reads_on => status.code() == Code::Unavailable,
                    Err(_) => !reads_on,
                    Ok(_) => false,
                };
                if !ended {
                    let read = read.map(|records| records.len());
                    failures.push(format!("reads on: {reads_on}, the scan ends with {read:?}"));
                }
                match closed {
                    Ok(closed) if (closed < GRACE) == reads_on => {}
                    closed => failures.push(format!("reads on: {reads_on}, closes in {closed:?}")),
                }
            }
            failures
        },
    );
}

/// Reads no key from the server at `target`, on a new connection, which doesn't
/// ask first whether the server serves, as those of a [`Client`] do.
async fn read_nothing(target: &str) -> Result<Option<Bytes>, Status> {
    let endpoint = build_endpoint(target, None).expect("a target of host:port");
    let connection = Connection::new(endpoint.connect_lazy());
    let method = "/io.oxia.proto.v1.OxiaClient/Read";
    let stream = connection.open(method, HeaderMap::new(), None).await?;
    let request = ReadRequest {
        shard: Some(SHARD),
        ..ReadRequest::default()
    };
    stream.send_last_message(request.encode_to_bytes()).await?;
    stream.message().await
}
