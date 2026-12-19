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

use std::collections::HashMap;
use std::future::pending;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use http::HeaderMap;
use oxia_common::constant::DEFAULT_NAMESPACE;
use oxia_proto::google::rpc::ErrorInfo;
use oxia_proto::io::oxia::proto::v1::{
    CloseSessionRequest, CreateSessionRequest, CreateSessionResponse, DeleteRangeRequest,
    DeleteRequest, GetRequest, GetSequenceUpdatesRequest, ListRequest as PbListRequest,
    NamespaceShardsAssignment, NotificationBatch, NotificationsRequest, PutRequest,
    RangeScanRequest as PbRangeScanRequest, ReadRequest as PbReadRequest, SessionHeartbeat,
    ShardAssignment, ShardAssignments, Status as PbStatus, WriteResponse,
};
use oxia_proto::replication::{
    BecomeLeaderRequest, BecomeLeaderRequestView, FreezeShardRequest, FreezeShardRequestView,
    NewTermRequest, NewTermRequestView,
};

use super::*;
use crate::controller::shards_director::tests::{Env, Sd, simulate};
use crate::db::tests::{Logs, poll_now, put, puts};
use crate::router::inbox::{Inbox, ToCore, inbox};
use crate::router::method::{Port, find};
use crate::router::shards::Shard;
use crate::router::stream::{CallerEnd, CoreId, Open, Streams, ToCaller, credit_of};

#[test]
fn test_leader_hint_without_client() {
    simulate(async |env| {
        let namespace = NamespaceShardsAssignment {
            assignments: vec![ShardAssignment {
                shard: 2,
                leader: b"leader:6648".to_vec(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let assignments = ShardAssignments {
            namespaces: [(DEFAULT_NAMESPACE.to_owned(), namespace)]
                .into_iter()
                .collect(),
            ..Default::default()
        };
        env.assignments.update(Arc::new(assignments.into()));
        let followed = env.shard(2);
        followed
            .get_or_create_follower(DEFAULT_NAMESPACE, 1, None)
            .await
            .unwrap();

        let (sender, _inbox) = inbox();
        let streams = Streams::new(CoreId(0), vec![sender]);
        let head = Open {
            method: find(Port::Public, "/io.oxia.proto.v1.OxiaClient/Read").unwrap(),
            shard: 2,
            term: None,
            metadata: HeaderMap::new(),
            deadline: None,
        };
        let (caller, end) = streams.open_here(head, Some(Bytes::from_static(b"\x08\x02")));
        Rc::clone(&followed).open(end);

        let ToCaller::Close(status) = caller.next().await else {
            panic!("the call got a response")
        };
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotLeader)
        );
        let info = ErrorInfo::decode_from_slice(&status.details()[0].value).unwrap();
        let hint: HashMap<_, _> = info.metadata.into_iter().collect();
        let expected = [("shard", "2"), ("leader", "leader:6648")]
            .map(|(key, value)| (key.to_owned(), value.to_owned()));
        assert_eq!(hint, HashMap::from(expected));
        Shard::close(followed).await;
    });
}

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
        led.get_leader().unwrap().close().await.unwrap();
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
fn test_write_request_validate_keys() {
    let invalid = b"\xff\xffoxia/term".to_vec();
    let range = |start: &[u8], end: &[u8]| WriteRequest {
        delete_ranges: vec![DeleteRangeRequest {
            start_inclusive: start.to_vec(),
            end_exclusive: end.to_vec(),
            ..DeleteRangeRequest::default()
        }],
        ..WriteRequest::default()
    };
    let delete = |key: &[u8]| DeleteRequest {
        key: key.to_vec(),
        ..DeleteRequest::default()
    };

    assert_eq!(validate_keys(&WriteRequest::default()), Ok(()));
    let valid = WriteRequest {
        puts: vec![put("a/b", "v"), put("键", "v")],
        deletes: vec![delete(b"a")],
        ..range(b"a", b"b")
    };
    assert_eq!(validate_keys(&valid), Ok(()));

    let invalid_requests = [
        puts(vec![put(&invalid, "v")]),
        WriteRequest {
            deletes: vec![delete(&invalid)],
            ..WriteRequest::default()
        },
        range(&invalid, b"b"),
        range(b"a", &invalid),
    ];
    for request in invalid_requests {
        let status = validate_keys(&request).unwrap_err();
        assert_eq!(status.code(), Code::InvalidArgument, "{}", status.message());
        assert!(status.message().contains("not valid UTF-8"), "{status}");
    }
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
        led.get_leader().unwrap().close().await.unwrap();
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
        let leader = led.get_leader().unwrap();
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
fn test_write_stream_sends_no_response_after_a_failed_write() {
    let mut both_written = 0;
    for n in 1..=10 {
        simulate(async |env| {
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
            if led.get_leader().unwrap().commit_offset() == 2 {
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
        let leader = led.get_leader().unwrap();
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
        let pending = led.get_leader().unwrap().get_status().await;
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

#[test]
fn test_log_failure() {
    let logs = capture_logs(|| {
        complain("Failed", LeaderError::DatabaseReplaced);
        complain("Redirected", LeaderError::NotLeader);
        complain("Unavailable", LeaderError::Closed);
        complain("Cancelled", LeaderError::Cancelled);
    });
    assert_eq!(logs.len(), 3, "{logs:?}");
    assert!(logs[0].contains("WARN"), "{logs:?}");
    assert!(logs[0].contains("Failed error="), "{logs:?}");
    assert!(logs[1].contains("DEBUG"), "{logs:?}");
    assert!(logs[1].contains("Redirected"), "{logs:?}");
    assert!(logs[2].contains("DEBUG"), "{logs:?}");
    assert!(logs[2].contains("Unavailable"), "{logs:?}");
}

#[test]
fn test_public_rpc_server_read() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new();
        // A value that fills a response by itself, and a small one
        let large = vec![b'x'; MAX_TOTAL_READ_VALUE_SIZE];
        let request = puts(vec![put("a", &large), put("b", "v")]);
        calls.call(&led, "Write", &request).await;

        let request = PbReadRequest {
            gets: ["a", "b"]
                .map(|key| GetRequest {
                    key: key.into(),
                    include_value: true,
                    ..GetRequest::default()
                })
                .to_vec(),
            ..PbReadRequest::default()
        };
        let (responses, status) = calls.call(&led, "Read", &request).await;
        assert_eq!(status.code(), Code::Ok, "{}", status.message());
        let values: Vec<Vec<Vec<u8>>> = responses
            .iter()
            .map(|message| {
                let response = ReadResponse::decode_from_slice(message).unwrap();
                response
                    .gets
                    .into_iter()
                    .filter_map(|get| get.value)
                    .collect()
            })
            .collect();
        assert_eq!(values, [vec![large], vec![b"v".to_vec()]]);

        // No gets, no response
        let (responses, status) = calls.call(&led, "Read", &PbReadRequest::default()).await;
        assert_eq!(status.code(), Code::Ok, "{}", status.message());
        assert!(responses.is_empty());

        led.get_leader().unwrap().close().await.unwrap();
        let (_, status) = calls.call(&led, "Read", &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotLeader)
        );
        Shard::close(led).await;
    });
}

#[test]
fn test_public_rpc_server_list() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new();
        // Keys that take more than a response
        let keys = many_keys();
        let request = puts(keys.iter().map(|key| put(key, "v")).collect());
        calls.call(&led, "Write", &request).await;

        let request = PbListRequest {
            start_inclusive: b"a".to_vec(),
            end_exclusive: b"z".to_vec(),
            ..PbListRequest::default()
        };
        let (responses, status) = calls.call(&led, "List", &request).await;
        assert_eq!(status.code(), Code::Ok, "{}", status.message());
        assert_eq!(responses.len(), 2);
        let listed: Vec<Vec<u8>> = responses
            .iter()
            .flat_map(|message| ListResponse::decode_from_slice(message).unwrap().keys)
            .collect();
        assert_eq!(listed, keys);

        led.get_leader().unwrap().close().await.unwrap();
        let (_, status) = calls.call(&led, "List", &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotLeader)
        );
        Shard::close(led).await;
    });
}

#[test]
fn test_public_rpc_server_range_scan() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new();
        // More records than a response takes
        let keys = many_keys();
        let request = puts(keys.iter().map(|key| put(key, "v")).collect());
        calls.call(&led, "Write", &request).await;

        let request = PbRangeScanRequest {
            start_inclusive: b"a".to_vec(),
            end_exclusive: b"z".to_vec(),
            ..PbRangeScanRequest::default()
        };
        let (responses, status) = calls.call(&led, "RangeScan", &request).await;
        assert_eq!(status.code(), Code::Ok, "{}", status.message());
        let counts: Vec<usize> = responses
            .iter()
            .map(|message| {
                RangeScanResponse::decode_from_slice(message)
                    .unwrap()
                    .records
                    .len()
            })
            .collect();
        assert_eq!(
            counts,
            [MAX_TOTAL_SCAN_BATCH_COUNT, MAX_TOTAL_SCAN_BATCH_COUNT, 100]
        );

        led.get_leader().unwrap().close().await.unwrap();
        let (_, status) = calls.call(&led, "RangeScan", &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotLeader)
        );
        Shard::close(led).await;
    });
}

/// The leader includes the end of the range of a List or a RangeScan with
/// end_inclusive only on a shard with FEATURE_RANGE_END_INCLUSIVE, and its
/// responses say so: if the range is empty, it sends one with no keys.
#[test]
fn test_public_rpc_server_list_and_range_scan_end_inclusive() {
    struct Case {
        feature: bool,
        end_inclusive: bool,
        keys: &'static [&'static str],
        applied: bool,
        responses: &'static [&'static [&'static str]],
    }
    let cases = [
        // included
        Case {
            feature: true,
            end_inclusive: true,
            keys: &["a", "b"],
            applied: true,
            responses: &[&["a", "b"]],
        },
        // included, empty
        Case {
            feature: true,
            end_inclusive: true,
            keys: &[],
            applied: true,
            responses: &[&[]],
        },
        // without the feature
        Case {
            feature: false,
            end_inclusive: true,
            keys: &["a"],
            applied: false,
            responses: &[&["a"]],
        },
        // without the feature, empty
        Case {
            feature: false,
            end_inclusive: true,
            keys: &[],
            applied: false,
            responses: &[],
        },
        // not requested
        Case {
            feature: true,
            end_inclusive: false,
            keys: &["a"],
            applied: false,
            responses: &[&["a"]],
        },
        // not requested, empty
        Case {
            feature: true,
            end_inclusive: false,
            keys: &[],
            applied: false,
            responses: &[],
        },
    ];
    for case in cases {
        simulate(async |env| {
            let features: &[Feature] = if case.feature {
                &[Feature::FEATURE_RANGE_END_INCLUSIVE]
            } else {
                &[]
            };
            let led = lead(&env, features).await;
            let calls = Calls::new();
            if !case.keys.is_empty() {
                let request = puts(case.keys.iter().map(|key| put(key, "v")).collect());
                calls.call(&led, "Write", &request).await;
            }

            let request = PbListRequest {
                start_inclusive: b"a".to_vec(),
                end_exclusive: b"b".to_vec(),
                end_inclusive: case.end_inclusive,
                ..PbListRequest::default()
            };
            let (responses, status) = calls.call(&led, "List", &request).await;
            assert_eq!(status.code(), Code::Ok, "{}", status.message());
            let mut listed = Vec::new();
            for message in responses {
                let response = ListResponse::decode_from_slice(&message).unwrap();
                assert_eq!(response.end_inclusive, case.applied);
                listed.push(response.keys);
            }
            assert_eq!(listed, expected_keys(case.responses));

            let request = PbRangeScanRequest {
                start_inclusive: b"a".to_vec(),
                end_exclusive: b"b".to_vec(),
                end_inclusive: case.end_inclusive,
                ..PbRangeScanRequest::default()
            };
            let (responses, status) = calls.call(&led, "RangeScan", &request).await;
            assert_eq!(status.code(), Code::Ok, "{}", status.message());
            let mut scanned = Vec::new();
            for message in responses {
                let response = RangeScanResponse::decode_from_slice(&message).unwrap();
                assert_eq!(response.end_inclusive, case.applied);
                scanned.push(
                    response
                        .records
                        .into_iter()
                        .filter_map(|r| r.key)
                        .collect::<Vec<_>>(),
                );
            }
            assert_eq!(scanned, expected_keys(case.responses));
            Shard::close(led).await;
        });
    }
}

#[test]
fn test_public_rpc_server_get_notifications() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new();
        let request = NotificationsRequest {
            shard: SHARD,
            start_offset_exclusive: Some(-1),
            ..NotificationsRequest::default()
        };
        let (caller, served) = calls.stream(&led, "GetNotifications", Some(message(&request)));
        calls.call(&led, "Write", &puts(vec![put("a", "v")])).await;
        // The batches of the entries without notifications come first
        let batch = loop {
            let ToCaller::Message(message) = caller.next().await else {
                panic!("no notifications")
            };
            let batch = NotificationBatch::decode_from_slice(&message).unwrap();
            if !batch.notifications.is_empty() {
                break batch;
            }
        };
        assert_eq!(batch.notifications[0].key.as_deref(), Some(&b"a"[..]));

        // The client goes away
        drop(caller);
        served.await;
        Shard::close(led).await;
    });
}

#[test]
fn test_public_rpc_server_get_notifications_leader_closed() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new();
        let request = NotificationsRequest {
            shard: SHARD,
            start_offset_exclusive: Some(-1),
            ..NotificationsRequest::default()
        };
        let (caller, served) = calls.stream(&led, "GetNotifications", Some(message(&request)));
        led.runtime().sleep(Duration::from_secs(1)).await;
        led.get_leader().unwrap().close().await.unwrap();
        let (_, status) = finish(&caller).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::ResourceUnavailable)
        );
        served.await;
        Shard::close(led).await;
    });
}

#[test]
fn test_public_rpc_server_get_sequence_updates() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            let led = lead(&env, &[]).await;
            let calls = Calls::new();
            let sequential = PutRequest {
                sequence_key_delta: vec![1],
                partition_key: Some("x".into()),
                ..put("a", "v")
            };
            calls.call(&led, "Write", &puts(vec![sequential])).await;

            let request = GetSequenceUpdatesRequest {
                shard: SHARD,
                key: b"a".to_vec(),
                ..GetSequenceUpdatesRequest::default()
            };
            let (caller, served) =
                calls.stream(&led, "GetSequenceUpdates", Some(message(&request)));
            let ToCaller::Message(message) = caller.next().await else {
                panic!("no sequence update")
            };
            let response = GetSequenceUpdatesResponse::decode_from_slice(&message).unwrap();
            assert_eq!(
                response.highest_sequence_key,
                format!("a-{:020}", 1).into_bytes()
            );

            // The waiter ends with the leader
            led.get_leader().unwrap().close().await.unwrap();
            let (_, status) = finish(&caller).await;
            assert_eq!(status.code(), Code::Ok, "{}", status.message());
            served.await;
            Shard::close(led).await;
        })
    });
    assert!(
        logs.iter()
            .any(|line| line.contains("Get sequence update request")),
        "{logs:?}"
    );
}

#[test]
fn test_public_rpc_server_get_sequence_updates_stream_done() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new();
        let request = GetSequenceUpdatesRequest {
            shard: SHARD,
            key: b"a".to_vec(),
            ..GetSequenceUpdatesRequest::default()
        };
        let (caller, served) = calls.stream(&led, "GetSequenceUpdates", Some(message(&request)));
        led.runtime().sleep(Duration::from_secs(1)).await;
        drop(caller);
        served.await;
        Shard::close(led).await;
    });
}

#[test]
fn test_public_rpc_server_get_sequence_updates_error() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        led.get_leader().unwrap().close().await.unwrap();
        let calls = Calls::new();
        let request = GetSequenceUpdatesRequest {
            shard: SHARD,
            key: b"a".to_vec(),
            ..GetSequenceUpdatesRequest::default()
        };
        let (responses, status) = calls.call(&led, "GetSequenceUpdates", &request).await;
        assert!(responses.is_empty());
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotLeader)
        );
        Shard::close(led).await;
    });
}

#[test]
fn test_public_rpc_server_sessions_not_leader() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            let led = lead(&env, &[]).await;
            led.get_leader().unwrap().close().await.unwrap();
            let calls = Calls::new();
            let create = CreateSessionRequest {
                shard: SHARD,
                ..CreateSessionRequest::default()
            };
            let (_, status) = calls.call(&led, "CreateSession", &create).await;
            assert_eq!(
                ProtocolError::from_status(&status),
                Some(ProtocolError::NodeIsNotLeader)
            );
            let heartbeat = SessionHeartbeat {
                shard: SHARD,
                session_id: 5,
                ..SessionHeartbeat::default()
            };
            let (_, status) = calls.call(&led, "KeepAlive", &heartbeat).await;
            assert_eq!(
                ProtocolError::from_status(&status),
                Some(ProtocolError::NodeIsNotLeader)
            );
            let close = CloseSessionRequest {
                shard: SHARD,
                ..CloseSessionRequest::default()
            };
            let (_, status) = calls.call(&led, "CloseSession", &close).await;
            assert_eq!(
                ProtocolError::from_status(&status),
                Some(ProtocolError::NodeIsNotLeader)
            );
            Shard::close(led).await;
        })
    });
    assert!(
        logs.iter().any(|line| line.contains("Session keep alive")),
        "{logs:?}"
    );
}

#[test]
fn test_public_rpc_server_sessions() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            let led = lead(&env, &[]).await;
            let calls = Calls::new();
            let request = CreateSessionRequest {
                shard: SHARD,
                session_timeout_ms: 5_000,
                ..CreateSessionRequest::default()
            };
            let (responses, status) = calls.call(&led, "CreateSession", &request).await;
            assert_eq!(status.code(), Code::Ok, "{}", status.message());
            let session = CreateSessionResponse::decode_from_slice(&responses[0])
                .unwrap()
                .session_id;

            let heartbeat = SessionHeartbeat {
                shard: SHARD,
                session_id: session,
                ..SessionHeartbeat::default()
            };
            let (responses, status) = calls.call(&led, "KeepAlive", &heartbeat).await;
            assert_eq!(status.code(), Code::Ok, "{}", status.message());
            assert_eq!(responses.len(), 1);

            let close = CloseSessionRequest {
                shard: SHARD,
                session_id: session,
                ..CloseSessionRequest::default()
            };
            let (responses, status) = calls.call(&led, "CloseSession", &close).await;
            assert_eq!(status.code(), Code::Ok, "{}", status.message());
            assert_eq!(responses.len(), 1);

            // The session is gone
            let (_, status) = calls.call(&led, "KeepAlive", &heartbeat).await;
            assert_eq!(
                ProtocolError::from_status(&status),
                Some(ProtocolError::SessionNotFound)
            );
            Shard::close(led).await;
        })
    });
    // The heartbeats are logged at debug level
    assert!(
        logs.iter().any(|line| line.contains("Session keep alive")),
        "{logs:?}"
    );
}

#[test]
fn test_public_rpc_server_close_session_error() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            let led = lead(&env, &[]).await;
            let calls = Calls::new();
            let close = CloseSessionRequest {
                shard: SHARD,
                session_id: 5,
                ..CloseSessionRequest::default()
            };
            let (_, status) = calls.call(&led, "CloseSession", &close).await;
            assert_eq!(
                ProtocolError::from_status(&status),
                Some(ProtocolError::SessionNotFound)
            );

            led.get_leader().unwrap().close().await.unwrap();
            let (_, status) = calls.call(&led, "CloseSession", &close).await;
            assert_eq!(
                ProtocolError::from_status(&status),
                Some(ProtocolError::NodeIsNotLeader)
            );
            let request = CreateSessionRequest {
                shard: SHARD,
                session_timeout_ms: 5_000,
                ..CreateSessionRequest::default()
            };
            let (_, status) = calls.call(&led, "CreateSession", &request).await;
            assert_eq!(
                ProtocolError::from_status(&status),
                Some(ProtocolError::NodeIsNotLeader)
            );
            Shard::close(led).await;
        })
    });
    // A session that is already gone is not worth a warning
    let warnings = logs
        .iter()
        .filter(|line| line.contains("Failed to close session"));
    assert_eq!(warnings.count(), 1, "{logs:?}");
}

/// A client that goes away before the shard reads its request ends the call
/// without an answer, whatever the method.
#[test]
fn test_public_rpc_server_call_cancelled_before_its_request() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new();
        let methods = [
            "Write",
            "WriteStream",
            "Read",
            "List",
            "RangeScan",
            "GetNotifications",
            "GetSequenceUpdates",
            "CreateSession",
            "KeepAlive",
            "CloseSession",
        ];
        for method in methods {
            let (caller, end) = calls.open(&led, method, None);
            drop(caller);
            serve(&led, end).await;
        }
        Shard::close(led).await;
    });
}

#[test]
fn test_public_rpc_server_call_cancelled_after_its_request() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new();
        let request = CreateSessionRequest {
            shard: SHARD,
            session_timeout_ms: 5_000,
            ..CreateSessionRequest::default()
        };
        let (caller, end) = calls.open(&led, "CreateSession", Some(message(&request)));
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
fn test_public_rpc_server_call_with_a_request_that_does_not_decode() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new();
        let request = Some(Bytes::from_static(b"\xff"));
        let (caller, served) = calls.stream(&led, "Write", request);
        let (_, status) = finish(&caller).await;
        served.await;
        assert_eq!(status.code(), Code::Internal);
        assert!(
            status
                .message()
                .starts_with("error decoding the request message"),
            "{status}"
        );
        Shard::close(led).await;
    });
}

/// A method that isn't for a shard, which the router answers itself.
#[test]
fn test_public_rpc_server_method_not_for_a_shard() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new();
        let (caller, served) = calls.stream(&led, "GetShardAssignments", None);
        let (_, status) = finish(&caller).await;
        assert_eq!(status.code(), Code::Unimplemented, "{}", status.message());
        served.await;
        Shard::close(led).await;
    });
}

#[test]
fn test_public_rpc_server_closed_director() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        Shard::close(Rc::clone(&led)).await;
        let (_, status) = Calls::new().call(&led, "Write", &puts(vec![])).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::ResourceUnavailable)
        );
    });
}

const SHARD: i64 = 1;

/// The director of [`SHARD`], whose leader leads term 1 alone, with
/// `features`.
async fn lead(env: &Env, features: &[Feature]) -> Rc<Sd> {
    lead_with(env, features, 1).await
}

async fn lead_with(env: &Env, features: &[Feature], replication_factor: u32) -> Rc<Sd> {
    let director = env.shard(SHARD);
    let leader = director
        .get_or_create_leader(DEFAULT_NAMESPACE, None)
        .await
        .unwrap();
    let new_term = NewTermRequest {
        shard: SHARD,
        term: 1,
        ..NewTermRequest::default()
    };
    let bytes = new_term.encode_to_vec();
    leader
        .new_term(&NewTermRequestView::decode_view(&bytes).unwrap())
        .await
        .unwrap();
    let become_leader = BecomeLeaderRequest {
        shard: SHARD,
        term: 1,
        replication_factor,
        features_supported: features.iter().map(|f| (*f).into()).collect(),
        ..BecomeLeaderRequest::default()
    };
    let bytes = become_leader.encode_to_vec();
    leader
        .become_leader(
            &BecomeLeaderRequestView::decode_view(&bytes).unwrap(),
            pending(),
        )
        .await
        .unwrap();
    director
}

async fn settle(director: &Sd) {
    director.runtime().sleep(Duration::from_secs(1)).await;
}

async fn within(director: &Sd, call: impl Future<Output = ()>) -> bool {
    let mut call = pin!(call);
    let mut settled = pin!(settle(director));
    poll_fn(|cx| {
        if call.as_mut().poll(cx).is_ready() {
            return Poll::Ready(true);
        }
        settled.as_mut().poll(cx).map(|()| false)
    })
    .await
}

/// The keys, from "a", that take two responses of a List and of a RangeScan.
fn many_keys() -> Vec<Vec<u8>> {
    (0..2100)
        .map(|i| format!("a-{i:04}-{}", "k".repeat(1024)).into_bytes())
        .collect()
}

fn expected_keys(responses: &[&[&str]]) -> Vec<Vec<Vec<u8>>> {
    responses
        .iter()
        .map(|keys| keys.iter().map(|key| key.as_bytes().to_vec()).collect())
        .collect()
}

/// Sends `request` on the stream of `caller`, once it may.
async fn write_on(caller: &CallerEnd, request: &WriteRequest) {
    caller.credit().await;
    caller.send(Bytes::from(request.encode_to_vec()));
}

/// The responses that are left on the stream of `caller`, and the status
/// that it ends with.
async fn finish(caller: &CallerEnd) -> (Vec<Bytes>, Status) {
    let mut responses = Vec::new();
    loop {
        match caller.next().await {
            ToCaller::Message(message) => {
                caller.grant(credit_of(&message));
                responses.push(message);
            }
            ToCaller::Close(status) => return (responses, status),
            ToCaller::NotHere(_) => panic!("the shard is here"),
        }
    }
}

/// The calls of the public port to the shards of a core.
struct Calls {
    streams: Rc<Streams>,
    _inbox: Inbox<ToCore>,
}

impl Calls {
    fn new() -> Self {
        let (sender, inbox) = inbox();
        Calls {
            streams: Streams::new(CoreId(0), vec![sender]),
            _inbox: inbox,
        }
    }

    /// Opens a call of `method` of `OxiaClient` to the shard of `director`.
    fn open(
        &self,
        director: &Rc<Sd>,
        method: &str,
        request: Option<Bytes>,
    ) -> (CallerEnd, ShardEnd) {
        let head = Open {
            method: find(
                Port::Public,
                &format!("/io.oxia.proto.v1.OxiaClient/{method}"),
            )
            .unwrap(),
            shard: director.shard(),
            term: None,
            metadata: HeaderMap::new(),
            deadline: None,
        };
        self.streams.open_here(head, request)
    }

    /// Opens a call as [`open`](Self::open), which the shard serves
    /// meanwhile: until the returned task ends.
    fn stream(
        &self,
        director: &Rc<Sd>,
        method: &str,
        request: Option<Bytes>,
    ) -> (CallerEnd, oxia_runtime::JoinHandle<()>) {
        let (caller, end) = self.open(director, method, request);
        let director = Rc::clone(director);
        let runtime = director.runtime().clone();
        let served = runtime.spawn(async move { serve(&director, end).await });
        (caller, served)
    }

    /// Calls `method` with `request`: its responses, and the status it ends
    /// with.
    async fn call(
        &self,
        director: &Rc<Sd>,
        method: &str,
        request: &impl Message,
    ) -> (Vec<Bytes>, Status) {
        let (caller, served) = self.stream(director, method, Some(message(request)));
        let answer = finish(&caller).await;
        served.await;
        answer
    }
}

fn message(request: &impl Message) -> Bytes {
    Bytes::from(request.encode_to_vec())
}

/// The lines that `run` logs from the module, from the debug level on.
fn capture_logs(run: impl FnOnce()) -> Vec<String> {
    // With a second subscriber, each log asks the subscriber of its thread
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .without_time()
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .finish();
    tracing::subscriber::with_default(subscriber, run);
    logs.text()
        .lines()
        .filter(|line| line.contains(" oxia_dataserver::public_rpc_server: "))
        .map(str::to_owned)
        .collect()
}
