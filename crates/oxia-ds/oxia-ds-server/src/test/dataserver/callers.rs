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

//! The tests of the changes of a shard whose caller goes away, or that wait for another server as this one
//! closes.

use std::net::TcpListener;
use std::time::{Duration, Instant};

use buffa::Message;
use oxia_proto::DEFAULT_NAMESPACE;
use oxia_proto::replication::{
    AddFollowerRequest, BecomeLeaderRequest, EntryId, GetStatusRequest, GetStatusResponse,
    NewTermResponse, ServingStatus, TruncateRequest,
};
use oxia_rpc::client::Client;

use super::fixtures::{
    Answer, BECOME_LEADER, DataDir, GET_STATUS, INSTANCE, NEW_TERM, TRUNCATE, boot, config,
    connect, coordinate, new_server, new_term_request, ports, seed_shard, start,
};

const ADD_FOLLOWER: &str = "/replication.OxiaCoordination/AddFollower";

/// The changes of the coordinator and of a leader go on to their end once those are gone, also one that still
/// waits for its turn. An election doesn't wait for its followers then.
#[compio::test]
async fn test_a_change_goes_on_without_its_caller() {
    let truncate = TruncateRequest {
        namespace: DEFAULT_NAMESPACE.into(),
        term: 2,
        head_entry_id: entry_id(1, 1).into(),
        ..TruncateRequest::default()
    };
    let _ports = ports();
    for (path, change, after) in [
        (
            NEW_TERM,
            new_term_request(3).encode_to_vec(),
            (ServingStatus::FENCED, 3),
        ),
        (
            TRUNCATE,
            truncate.encode_to_vec(),
            (ServingStatus::FOLLOWER, 2),
        ),
    ] {
        let dir = DataDir::new("slots-caller");
        seed_shard(&dir, DEFAULT_NAMESPACE, 0..=1, 0).await;
        let server = boot(new_server(config(1, &dir))).await.unwrap();
        let (client, silent) = (connect(server.internal_port()), silent());
        fence(&client).await;
        let electing = begin(&client, BECOME_LEADER, &become_leader(&[&silent])).await;
        // It has its turn after the election
        let changing = begin(&client, path, &change).await;
        assert_eq!(status(&client).await, (ServingStatus::FENCED, 2), "{path}");

        drop(changing);
        status(&client).await;
        drop(electing);
        let changed = async {
            while status(&client).await != after {
                oxia_rt::sleep(Duration::from_millis(1)).await;
            }
        };
        let changed = oxia_rt::timeout(Duration::from_secs(10), changed).await;
        changed.unwrap_or_else(|_| panic!("{path} goes with its caller, or never has its turn"));
        server.close().await.unwrap();
    }
}

/// A server that closes waits for no other: not for the election of a caller who still waits, with a change
/// behind it whose caller is gone, nor for a follower that joins without its caller. It cuts none of them after
/// the 5 s that a port gives its calls.
#[compio::test]
async fn test_a_close_waits_for_no_other_server() {
    let add_follower = |name: String| AddFollowerRequest {
        term: 2,
        follower_name: name.into(),
        // Past the last entry of the leader: it is to truncate its log
        follower_head_entry_id: entry_id(1, 5).into(),
        observer: true,
        ..AddFollowerRequest::default()
    };
    let _ports = ports();
    for joins in [false, true] {
        let dir = DataDir::new("slots-waits");
        seed_shard(&dir, DEFAULT_NAMESPACE, 0..=1, 0).await;
        let server = boot(new_server(config(1, &dir))).await.unwrap();
        let (client, silent) = (connect(server.internal_port()), silent());
        fence(&client).await;
        let electing = if joins {
            let led = begin(&client, BECOME_LEADER, &become_leader(&[])).await;
            led.end().await.unwrap();
            let name = silent.local_addr().unwrap().to_string();
            let request = add_follower(name).encode_to_vec();
            drop(begin(&client, ADD_FOLLOWER, &request).await);
            None
        } else {
            let electing = begin(&client, BECOME_LEADER, &become_leader(&[&silent])).await;
            let request = new_term_request(3).encode_to_vec();
            drop(begin(&client, NEW_TERM, &request).await);
            Some(electing)
        };
        // It has called the other one
        silent.accept().unwrap();
        status(&client).await;

        let closing = Instant::now();
        server.close().await.unwrap();
        let took = closing.elapsed();
        assert!(took < Duration::from_secs(5), "{joins}: {took:?}");
        if let Some(electing) = electing {
            electing.end().await.unwrap_err();
        }
    }
}

/// A data server that takes a connection, and never answers.
fn silent() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").unwrap()
}

fn entry_id(term: i64, offset: i64) -> EntryId {
    EntryId {
        term,
        offset,
        ..EntryId::default()
    }
}

/// Fences the shard in the term 2, with the entries of the term 1 in its log.
async fn fence(client: &Client) {
    let fenced: NewTermResponse = coordinate(client, NEW_TERM, &new_term_request(2)).await;
    assert_eq!(fenced.head_entry_id, entry_id(1, 1).into());
}

/// The election of the leader of the term 2, with `followers` whose logs are empty.
fn become_leader(followers: &[&TcpListener]) -> Vec<u8> {
    let followers = followers.iter().map(|follower| {
        let name = follower.local_addr().unwrap().to_string();
        (name, entry_id(-1, -1))
    });
    let request = BecomeLeaderRequest {
        namespace: DEFAULT_NAMESPACE.into(),
        term: 2,
        replication_factor: 1 + u32::try_from(followers.len()).unwrap(),
        follower_maps: followers.collect(),
        ..BecomeLeaderRequest::default()
    };
    request.encode_to_vec()
}

/// Starts a call, which the server has begun once this returns. Dropped, its caller is gone.
async fn begin(client: &Client, path: &str, message: &[u8]) -> Answer {
    let answer = start(client, path, &INSTANCE, &[message]).await;
    // The server takes the calls of a connection in their order
    status(client).await;
    answer
}

/// The status of the shard, and its term. The end of an earlier call of `client` has come by then.
async fn status(client: &Client) -> (ServingStatus, i64) {
    let request = GetStatusRequest::default();
    let status: GetStatusResponse = coordinate(client, GET_STATUS, &request).await;
    (status.status.as_known().unwrap(), status.term)
}
