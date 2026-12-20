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

use std::pin::pin;

use buffa::{Message, MessageView};
use oxia_common::constant::ProtocolError;
use oxia_common::rpc::grpc::Code;
use oxia_proto::io::oxia::proto::v1::{
    DeleteRangeRequest, DeleteRequest, PutRequest, Status as PbStatus, WriteRequest, WriteResponse,
};
use oxia_proto::replication::{FreezeShardRequest, FreezeShardRequestView};

use super::fixtures::{Calls, SHARD, finish, lead, lead_with, message, settle, within, write_on};
use crate::controller::shards_director::tests::{simulate, simulate_once};
use crate::db::tests::{poll_now, put, puts};
use crate::public_rpc_server::serve;
use crate::public_rpc_server::writes::MAX_WRITE_STREAM_PENDING_WRITES;
use crate::router::shards::Shard;
use crate::router::stream::{ToCaller, credit_of};

#[test]
fn test_public_rpc_server_write() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new();

        let request = puts(vec![put("a", "v")]);
        let request = WriteRequest {
            deletes: vec![DeleteRequest {
                key: b"b".to_vec(),
                ..DeleteRequest::default()
            }],
            delete_ranges: vec![DeleteRangeRequest {
                start_inclusive: b"c".to_vec(),
                end_exclusive: b"d".to_vec(),
                ..DeleteRangeRequest::default()
            }],
            ..request
        };
        let (responses, status) = calls.call(&led, "Write", &request).await;
        assert_eq!(status.code(), Code::Ok, "{}", status.message());
        let response = WriteResponse::decode_from_slice(&responses[0]).unwrap();
        assert_eq!(response.puts[0].status, PbStatus::OK);

        // A write that the leader fails
        led.leader().unwrap().close().await.unwrap();
        let (_, status) = calls.call(&led, "Write", &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotLeader)
        );
        Shard::close(led).await;
    });
}

#[test]
fn test_write_rejects_key_that_is_not_valid_utf8() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new();
        let invalid = b"\xff\xffoxia/term".to_vec();
        let requests = [
            puts(vec![put(&invalid, "v")]),
            WriteRequest {
                deletes: vec![DeleteRequest {
                    key: invalid.clone(),
                    ..DeleteRequest::default()
                }],
                ..WriteRequest::default()
            },
            WriteRequest {
                delete_ranges: vec![DeleteRangeRequest {
                    start_inclusive: b"a".to_vec(),
                    end_exclusive: invalid.clone(),
                    ..DeleteRangeRequest::default()
                }],
                ..WriteRequest::default()
            },
        ];
        for request in requests {
            let (_, status) = calls.call(&led, "Write", &request).await;
            assert_eq!(status.code(), Code::InvalidArgument, "{}", status.message());
        }
        Shard::close(led).await;
    });
}

#[test]
fn test_write_client_close() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new();
        let (caller, served) = calls.stream(&led, "WriteStream", None);

        write_on(&caller, &puts(vec![put("test-key", "test-value")])).await;
        let ToCaller::Message(message) = caller.next().await else {
            panic!("the write got no response")
        };
        let response = WriteResponse::decode_from_slice(&message).unwrap();
        assert_eq!(response.puts[0].status, PbStatus::OK);

        // The client closes its side: the stream ends with no more responses
        caller.half_close();
        let (responses, status) = finish(&caller).await;
        assert!(responses.is_empty());
        assert_eq!(status.code(), Code::Ok, "{}", status.message());
        served.await;
        Shard::close(led).await;
    });
}

#[test]
fn test_write_stream_rejects_key_that_is_not_valid_utf8() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new();
        let (caller, served) = calls.stream(&led, "WriteStream", None);

        write_on(&caller, &puts(vec![put("valid-key", "v")])).await;
        let ToCaller::Message(_) = caller.next().await else {
            panic!("the write got no response")
        };
        write_on(&caller, &puts(vec![put(b"\xff\xffoxia/term", "v")])).await;
        let (_, status) = finish(&caller).await;
        assert_eq!(status.code(), Code::InvalidArgument, "{}", status.message());
        served.await;
        Shard::close(led).await;
    });
}

/// Closing the leader ends the write streams open on it, idle ones included,
/// with a retryable error, so that the client retries its writes on the next
/// leader, as Go's.
#[test]
fn test_write_stream_leader_controller_closed() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new();
        let (caller, served) = calls.stream(&led, "WriteStream", None);

        write_on(&caller, &puts(vec![put("test-key", "test-value")])).await;
        let ToCaller::Message(_) = caller.next().await else {
            panic!("the write got no response")
        };
        led.leader().unwrap().close().await.unwrap();
        let (_, status) = finish(&caller).await;
        let error = ProtocolError::from_status(&status);
        assert_eq!(error, Some(ProtocolError::NodeIsNotLeader), "{status:?}");
        served.await;
        Shard::close(led).await;
    });
}

/// The client goes away: the stream ends, with the writes it proposed.
#[test]
fn test_write_stream_ends_when_the_client_cancels() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new();
        let (caller, served) = calls.stream(&led, "WriteStream", None);
        write_on(&caller, &puts(vec![put("a", "v")])).await;
        drop(caller);
        served.await;
        Shard::close(led).await;
    });
}

/// The client goes away once it closed its side: the stream ends without
/// the responses of the writes it proposed.
#[test]
fn test_write_stream_ends_when_the_client_cancels_after_its_close() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new();
        let request = message(&puts(vec![put("a", "v")]));
        let (caller, end) = calls.open(&led, "WriteStream", Some(request));
        caller.half_close();
        {
            let mut served = pin!(serve(&led, end));
            assert!(poll_now(served.as_mut()).is_pending());
            drop(caller);
            served.await;
        }
        Shard::close(led).await;
    });
}

#[test]
fn test_write_stream_slow_client_does_not_block_write_callbacks() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let leader = led.leader().unwrap();
        let calls = Calls::new();
        let (caller, served) = calls.stream(&led, "WriteStream", None);
        let total = MAX_WRITE_STREAM_PENDING_WRITES + 100;
        let request = |i: usize| puts((0..64).map(|j| put(format!("k-{i}-{j}"), "v")).collect());
        let mut sent = 0;
        while sent < total && within(&led, caller.credit()).await {
            caller.send(message(&request(sent)));
            sent += 1;
        }
        assert!(sent >= MAX_WRITE_STREAM_PENDING_WRITES, "{sent}");
        assert!(sent < total, "{sent}");

        let (_, status) = calls
            .call(&led, "Write", &puts(vec![put("other", "v")]))
            .await;
        assert_eq!(status.code(), Code::Ok, "{}", status.message());
        assert_eq!(leader.commit_offset(), i64::try_from(sent).unwrap());

        let mut versions = Vec::new();
        for i in 0..total {
            if i == sent {
                for rest in sent..total {
                    write_on(&caller, &request(rest)).await;
                }
                caller.half_close();
            }
            let ToCaller::Message(message) = caller.next().await else {
                panic!("a write got no response")
            };
            caller.grant(credit_of(&message));
            let response = WriteResponse::decode_from_slice(&message).unwrap();
            assert_eq!(response.puts[0].status, PbStatus::OK);
            versions.push(response.puts[0].version.as_option().unwrap().version_id);
        }
        assert!(versions.is_sorted_by(|a, b| a < b), "{versions:?}");
        let (responses, status) = finish(&caller).await;
        assert!(responses.is_empty());
        assert_eq!(status.code(), Code::Ok, "{}", status.message());
        served.await;
        Shard::close(led).await;
    });
}

#[test]
#[cfg_attr(compio_sim, ignore = "sim: asserts what varies across seeds")]
fn test_write_stream_sends_no_response_after_a_failed_write() {
    let mut both_written = 0;
    for n in 1..=10 {
        simulate_once(async |env| {
            let led = lead(&env, &[]).await;
            let calls = Calls::new();
            let (caller, served) = calls.stream(&led, "WriteStream", None);
            let rejected = PutRequest {
                sequence_key_delta: vec![1],
                ..put("s", "v")
            };
            env.fs.pause_at(n);
            write_on(&caller, &puts(vec![rejected])).await;
            write_on(&caller, &puts(vec![put("a", "v")])).await;

            let (responses, status) = finish(&caller).await;
            assert!(responses.is_empty(), "{n}: {responses:?}");
            assert_eq!(status.code(), Code::Unknown, "{n}");
            assert!(
                status.message().contains("invalid sequential key"),
                "{n}: {status}"
            );
            served.await;
            let (_, status) = calls.call(&led, "Write", &puts(vec![put("b", "v")])).await;
            assert_eq!(status.code(), Code::Ok, "{n}: {}", status.message());
            if led.leader().unwrap().commit_offset() == 2 {
                both_written += 1;
            }
            Shard::close(led).await;
        });
    }
    assert!(both_written > 0);
}

#[test]
fn test_write_stream_ends_at_once_when_a_write_fails() {
    simulate(async |env| {
        let led = lead_with(&env, &[], 2).await;
        let leader = led.leader().unwrap();
        let calls = Calls::new();
        let (caller, served) = calls.stream(&led, "WriteStream", None);
        write_on(&caller, &puts(vec![put("a", "v")])).await;
        settle(&led).await;
        let freeze = FreezeShardRequest {
            shard: SHARD,
            term: 1,
            frozen: true,
            ..FreezeShardRequest::default()
        };
        let bytes = freeze.encode_to_vec();
        let request = FreezeShardRequestView::decode_view(&bytes).unwrap();
        leader.freeze(&request).await.unwrap();
        write_on(&caller, &puts(vec![put("b", "v")])).await;

        let (responses, status) = finish(&caller).await;
        assert!(responses.is_empty(), "{responses:?}");
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotLeader),
            "{status}"
        );
        served.await;
        let pending = leader.get_status().await;
        assert_eq!((pending.head_offset, pending.commit_offset), (0, -1));
        Shard::close(led).await;
    });
}

#[test]
fn test_write_stream_ends_while_waiting_for_a_response() {
    simulate(async |env| {
        let led = lead_with(&env, &[], 2).await;
        let calls = Calls::new();
        let (caller, served) = calls.stream(&led, "WriteStream", None);
        write_on(&caller, &puts(vec![put("a", "v")])).await;
        settle(&led).await;
        let pending = led.leader().unwrap().get_status().await;
        assert_eq!((pending.head_offset, pending.commit_offset), (0, -1));

        drop(caller);
        served.await;
        Shard::close(led).await;
    });
}

#[test]
fn test_write_stream_ends_when_cancelled_while_waiting_for_a_pending_write() {
    simulate(async |env| {
        let led = lead_with(&env, &[], 2).await;
        let calls = Calls::new();
        let (caller, served) = calls.stream(&led, "WriteStream", None);
        let mut sent = 0;
        while within(&led, caller.credit()).await {
            caller.send(message(&puts(vec![put(format!("k-{sent}"), "v")])));
            sent += 1;
        }
        assert!(sent > MAX_WRITE_STREAM_PENDING_WRITES, "{sent}");

        drop(caller);
        assert!(within(&led, served).await);
        Shard::close(led).await;
    });
}

/// A client that cancels its stream after it closed its side ends it, as Go's
/// streams end with their context, while its writes wait for a follower.
#[test]
fn test_write_stream_ends_when_cancelled_after_the_client_closed_its_side() {
    simulate(async |env| {
        let led = lead_with(&env, &[], 2).await;
        let calls = Calls::new();
        let (caller, served) = calls.stream(&led, "WriteStream", None);
        write_on(&caller, &puts(vec![put("a", "v")])).await;
        caller.half_close();
        settle(&led).await;

        drop(caller);
        assert!(within(&led, served).await);
        Shard::close(led).await;
    });
}

#[test]
fn test_write_stream_client_closes_while_waiting_for_a_pending_write() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new();
        let (caller, served) = calls.stream(&led, "WriteStream", None);
        let mut sent = 0;
        while within(&led, caller.credit()).await {
            let keys = (0..64).map(|j| put(format!("k-{sent}-{j}"), "v"));
            caller.send(message(&puts(keys.collect())));
            sent += 1;
        }
        assert!(sent > MAX_WRITE_STREAM_PENDING_WRITES, "{sent}");

        caller.half_close();
        let (responses, status) = finish(&caller).await;
        assert_eq!(responses.len(), sent);
        assert_eq!(status.code(), Code::Ok, "{}", status.message());
        served.await;
        Shard::close(led).await;
    });
}
