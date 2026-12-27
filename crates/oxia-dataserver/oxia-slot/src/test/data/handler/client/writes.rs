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
use std::rc::Rc;
use std::time::Duration;

use buffa::Message;
use oxia_db::tests::{poll_now, put, puts};
use oxia_error::{Code, ProtocolError};
use oxia_proto::io::oxia::proto::v1::{
    DeleteRangeRequest, DeleteRequest, PutRequest, Status as PbStatus, WriteRequest, WriteResponse,
};
use oxia_shard::ShardControl;
use oxia_shard::tests::simulate;

use super::fixtures::{
    Calls, ToCaller, fence, finish, lead, lead_with, message, serve, settle, within, write_on,
};
use oxia_shard::MAX_WRITE_STREAM_PENDING_WRITES;

#[compio::test]
async fn test_public_rpc_server_write() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new(&env);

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
        fence(&led).await;
        let (_, status) = calls.call(&led, "Write", &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotLeader)
        );
        led.close().await.unwrap();
    })
    .await;
}

/// The shard has a write as soon as its call runs, and goes on with it if the client goes away.
#[compio::test]
async fn test_public_rpc_server_write_goes_on_without_its_client() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new(&env);
        let request = message(&puts(vec![put("a", "v")]));
        let (_caller, end) = calls.open(&led, "Write", request);
        {
            let mut served = pin!(serve(end));
            assert!(poll_now(served.as_mut()).is_pending());
        }
        let applied = async {
            while led.applied_offset().await < 0 {
                oxia_rt::sleep(Duration::from_millis(1)).await;
            }
        };
        let applied = oxia_rt::timeout(Duration::from_secs(10), applied).await;
        applied.expect("the write went with its client");
        led.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_write_rejects_key_that_is_not_valid_utf8() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new(&env);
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
        led.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_write_client_close() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new(&env);
        let (caller, served) = calls.write_stream(&led).await;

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
        served.await.unwrap();
        led.close().await.unwrap();
    })
    .await;
}

/// A `WriteStream` names its shard, and its namespace, in its headers, which
/// are read before anything else.
#[compio::test]
async fn test_write_stream_shard_reads_the_headers() {
    simulate(async |env| {
        let calls = Calls::new(&env);
        let shard = |id| ("shard-id", id);
        let namespace = ("namespace", "default");
        let end_of = async |headers: &[(&'static str, &'static str)]| {
            let (caller, _) = calls.write_stream_with(headers.iter().copied()).await;
            finish(&caller).await.1
        };
        // The slot has no shard 7
        let status = end_of(&[shard("7"), namespace]).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotLeader)
        );

        for headers in [
            &[namespace][..],
            &[shard("7")],
            &[shard("x"), namespace],
            &[shard("7"), shard("8"), namespace],
        ] {
            let status = end_of(headers).await;
            assert_eq!(status.code(), Code::Unknown, "{headers:?}: {status:?}");
        }
    })
    .await;
}

#[compio::test]
async fn test_write_stream_rejects_key_that_is_not_valid_utf8() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new(&env);
        let (caller, served) = calls.write_stream(&led).await;

        write_on(&caller, &puts(vec![put("valid-key", "v")])).await;
        let ToCaller::Message(_) = caller.next().await else {
            panic!("the write got no response")
        };
        write_on(&caller, &puts(vec![put(b"\xff\xffoxia/term", "v")])).await;
        let (_, status) = finish(&caller).await;
        assert_eq!(status.code(), Code::InvalidArgument, "{}", status.message());
        served.await.unwrap();
        led.close().await.unwrap();
    })
    .await;
}

/// Closing the leader ends the write streams open on it, idle ones included,
/// with a retryable error, so that the client retries its writes on the next
/// leader, as Go's.
#[compio::test]
async fn test_write_stream_leader_controller_closed() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new(&env);
        let (caller, served) = calls.write_stream(&led).await;

        write_on(&caller, &puts(vec![put("test-key", "test-value")])).await;
        let ToCaller::Message(_) = caller.next().await else {
            panic!("the write got no response")
        };
        led.close().await.unwrap();
        let (_, status) = finish(&caller).await;
        let error = ProtocolError::from_status(&status);
        assert_eq!(error, Some(ProtocolError::NodeIsNotLeader), "{status:?}");
        served.await.unwrap();
        led.close().await.unwrap();
    })
    .await;
}

/// The client goes away: the stream ends, with the writes it proposed.
#[compio::test]
async fn test_write_stream_ends_when_the_client_cancels() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new(&env);
        let (caller, served) = calls.write_stream(&led).await;
        write_on(&caller, &puts(vec![put("a", "v")])).await;
        drop(caller);
        served.await.unwrap();
        led.close().await.unwrap();
    })
    .await;
}

/// The client goes away once it closed its side: the stream ends without
/// the responses of the writes it proposed.
#[compio::test]
async fn test_write_stream_ends_when_the_client_cancels_after_its_close() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new(&env);
        let (caller, served) = calls.write_stream(&led).await;
        caller.send(puts(vec![put("a", "v")])).await;
        caller.half_close();
        drop(caller);
        served.await.unwrap();
        led.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_write_stream_slow_client_does_not_block_write_callbacks() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new(&env);
        let (caller, served) = calls.write_stream(&led).await;
        let request = |i: usize| puts((0..64).map(|j| put(format!("k-{i}-{j}"), "v")).collect());
        let mut sent = 0;
        while within(caller.send(request(sent))).await {
            sent += 1;
        }
        // The answers that it doesn't take hold up its writes: they fill the window of the call. The one
        // that waits for room goes with the next one
        let total = sent + 100;

        let (_, status) = calls
            .call(&led, "Write", &puts(vec![put("other", "v")]))
            .await;
        assert_eq!(status.code(), Code::Ok, "{}", status.message());
        let mut versions = Vec::new();
        for i in 0..total {
            if i == sent {
                for rest in sent + 1..total {
                    write_on(&caller, &request(rest)).await;
                }
                caller.half_close();
            }
            let ToCaller::Message(message) = caller.next().await else {
                panic!("a write got no response")
            };
            let response = WriteResponse::decode_from_slice(&message).unwrap();
            assert_eq!(response.puts[0].status, PbStatus::OK);
            versions.push(response.puts[0].version.as_option().unwrap().version_id);
        }
        assert!(versions.is_sorted_by(|a, b| a < b), "{versions:?}");
        let (responses, status) = finish(&caller).await;
        assert!(responses.is_empty());
        assert_eq!(status.code(), Code::Ok, "{}", status.message());
        served.await.unwrap();
        led.close().await.unwrap();
    })
    .await;
}

/// A client may send as many small writes as the shard takes at once before it reads one response: it
/// gets all of them.
#[compio::test]
async fn test_write_stream_of_a_client_that_sends_all_before_it_reads() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let (caller, served) = Calls::new(&env).write_stream(&led).await;
        for i in 0..MAX_WRITE_STREAM_PENDING_WRITES {
            let write = puts(vec![put(format!("k-{i}"), "v")]);
            let sent = oxia_rt::timeout(Duration::from_secs(10), caller.send(write)).await;
            sent.expect("the shard takes the write");
        }
        caller.half_close();
        let (responses, status) = finish(&caller).await;
        assert_eq!(status.code(), Code::Ok, "{}", status.message());
        assert_eq!(responses.len(), MAX_WRITE_STREAM_PENDING_WRITES);
        served.await.unwrap();
        led.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_write_stream_sends_no_response_after_a_failed_write() {
    let mut both_written = 0;
    for n in 1..=10 {
        simulate(async |env| {
            let led = lead(&env, &[]).await;
            let calls = Calls::new(&env);
            let (caller, served) = calls.write_stream(&led).await;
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
            served.await.unwrap();
            let (_, status) = calls.call(&led, "Write", &puts(vec![put("b", "v")])).await;
            assert_eq!(status.code(), Code::Ok, "{n}: {}", status.message());
            if led.applied_offset().await == 2 {
                both_written += 1;
            }
            led.close().await.unwrap();
        })
        .await;
    }
    assert!(both_written > 0);
}

#[compio::test]
async fn test_write_stream_ends_at_once_when_a_write_fails() {
    simulate(async |env| {
        let led = lead_with(&env, &[], 2).await;
        let leader = Rc::clone(&led);
        let calls = Calls::new(&env);
        let (caller, served) = calls.write_stream(&led).await;
        write_on(&caller, &puts(vec![put("a", "v")])).await;
        settle().await;
        leader.freeze(1, true).await.unwrap();
        write_on(&caller, &puts(vec![put("b", "v")])).await;

        let (responses, status) = finish(&caller).await;
        assert!(responses.is_empty(), "{responses:?}");
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotLeader),
            "{status}"
        );
        served.await.unwrap();
        let pending = leader.get_status().await.unwrap();
        assert_eq!((pending.head_offset, pending.commit_offset), (0, -1));
        led.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_write_stream_ends_while_waiting_for_a_response() {
    simulate(async |env| {
        let led = lead_with(&env, &[], 2).await;
        let calls = Calls::new(&env);
        let (caller, served) = calls.write_stream(&led).await;
        write_on(&caller, &puts(vec![put("a", "v")])).await;
        settle().await;
        let pending = led.get_status().await.unwrap();
        assert_eq!((pending.head_offset, pending.commit_offset), (0, -1));

        drop(caller);
        served.await.unwrap();
        led.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_write_stream_ends_when_cancelled_while_waiting_for_a_pending_write() {
    simulate(async |env| {
        let led = lead_with(&env, &[], 2).await;
        let calls = Calls::new(&env);
        let (caller, served) = calls.write_stream(&led).await;
        let mut sent = 0;
        let request = |i: usize| puts(vec![put(format!("k-{i}"), "v")]);
        while within(caller.send(request(sent))).await {
            sent += 1;
        }
        assert!(sent > MAX_WRITE_STREAM_PENDING_WRITES, "{sent}");

        drop(caller);
        assert!(within(async { served.await.unwrap() }).await);
        led.close().await.unwrap();
    })
    .await;
}

/// A client that cancels its stream after it closed its side ends it, as Go's
/// streams end with their context, while its writes wait for a follower.
#[compio::test]
async fn test_write_stream_ends_when_cancelled_after_the_client_closed_its_side() {
    simulate(async |env| {
        let led = lead_with(&env, &[], 2).await;
        let calls = Calls::new(&env);
        let (caller, served) = calls.write_stream(&led).await;
        write_on(&caller, &puts(vec![put("a", "v")])).await;
        caller.half_close();
        settle().await;

        drop(caller);
        assert!(within(async { served.await.unwrap() }).await);
        led.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_write_stream_client_closes_while_waiting_for_a_pending_write() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new(&env);
        let (caller, served) = calls.write_stream(&led).await;
        let mut sent = 0;
        let request = |i: usize| puts((0..64).map(|j| put(format!("k-{i}-{j}"), "v")).collect());
        while within(caller.send(request(sent))).await {
            sent += 1;
        }

        caller.half_close();
        let (responses, status) = finish(&caller).await;
        // With the one that waited for room
        assert_eq!(responses.len(), sent + 1);
        assert_eq!(status.code(), Code::Ok, "{}", status.message());
        served.await.unwrap();
        led.close().await.unwrap();
    })
    .await;
}
