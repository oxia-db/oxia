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

use std::rc::Rc;

use crate::slot::ShardAssignmentsDispatcher;
use buffa::{Message, MessageView};
use oxia_db::tests::{get_value, put, puts};
use oxia_error::{Code, ProtocolError};
use oxia_proto::io::oxia::proto::v1::{
    GetRequest, GetResponse, KeyComparisonType, ListRequest as PbListRequest, ListRequestView,
    ListResponse, NotificationsRequest, RangeScanRequest as PbRangeScanRequest,
    RangeScanRequestView, RangeScanResponse, ReadRequest as PbReadRequest, ReadRequestView,
    ReadResponse,
};
use oxia_proto::replication::Feature;
use oxia_shard::Shard;
use oxia_shard::rpc::LocalClient;
use oxia_shard::tests::{simulate, simulate_once};

use super::fixtures::{
    Calls, SHARD, ToCaller, expected_keys, fence, handlers, lead, lead_cold, many_keys, message,
};
use crate::service::client::{
    MAX_TOTAL_LIST_KEY_SIZE, MAX_TOTAL_READ_VALUE_SIZE, MAX_TOTAL_SCAN_BATCH_COUNT,
};

#[test]
fn test_public_rpc_server_read() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new(&env);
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

        fence(&led).await;
        let (_, status) = calls.call(&led, "Read", &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotLeader)
        );
        led.close().await.unwrap();
    });
}

#[test]
fn test_public_rpc_server_list() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new(&env);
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

        fence(&led).await;
        let (_, status) = calls.call(&led, "List", &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotLeader)
        );
        led.close().await.unwrap();
    });
}

#[test]
fn test_public_rpc_server_range_scan() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new(&env);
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

        fence(&led).await;
        let (_, status) = calls.call(&led, "RangeScan", &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotLeader)
        );
        led.close().await.unwrap();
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
            let calls = Calls::new(&env);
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
            led.close().await.unwrap();
        });
    }
}

/// The messages of a Read and of a RangeScan, encoded a response at a time,
/// are the bytes of the `ReadResponse`s and the `RangeScanResponse`s that Go's
/// batcher builds. Not in the Go tests.
#[test]
fn test_public_rpc_server_read_and_range_scan_messages() {
    simulate(async |env| {
        let led = lead(&env, &[Feature::FEATURE_RANGE_END_INCLUSIVE]).await;
        let leader = Rc::clone(&led);
        let calls = Calls::new(&env);
        let half = vec![b'v'; MAX_TOTAL_READ_VALUE_SIZE / 2];
        // A Read counts the 3 bytes of the length of a value too
        let full = vec![b'v'; MAX_TOTAL_READ_VALUE_SIZE - 3];
        let mut records = vec![put("a-0", &half), put("a-1", &half)];
        records.extend(
            (0..MAX_TOTAL_SCAN_BATCH_COUNT).map(|i| put(format!("b-{i:04}"), [b'v'; 1536])),
        );
        records.extend([put("c-0", &half), put("c-1", ""), put("d", &full)]);
        calls.call(&led, "Write", &puts(records)).await;

        let floor = GetRequest {
            key: b"b".to_vec(),
            comparison_type: KeyComparisonType::FLOOR.into(),
            ..GetRequest::default()
        };
        let request = PbReadRequest {
            gets: vec![
                get_value("d"),
                get_value("b"),
                floor,
                get_value("c-1"),
                get_value("d"),
            ],
            ..PbReadRequest::default()
        };
        let bytes = request.encode_to_vec();
        let mut gets = Vec::new();
        leader
            .read_each(
                &ReadRequestView::decode_view(&bytes).unwrap(),
                async |response: &GetResponse| {
                    gets.push(response.clone());
                    Ok(())
                },
            )
            .await
            .unwrap();
        // The first get fills a message, and the last one fills the second
        let second = gets.split_off(1);
        let expected = [gets, second].map(|gets| {
            let response = ReadResponse {
                gets,
                ..ReadResponse::default()
            };
            response.encode_to_vec()
        });
        let (responses, status) = calls.call(&led, "Read", &request).await;
        assert_eq!(status.code(), Code::Ok, "{}", status.message());
        assert!(responses == expected);

        // The range of each scan, and the records of each of its messages
        let scans: [(&str, &str, &[usize]); 3] = [
            // Full by its values, then by its records, then the rest
            ("a", "c-1", &[2, MAX_TOTAL_SCAN_BATCH_COUNT, 2]),
            // Nothing after a full message
            ("a", "a-1", &[2]),
            // Nothing in the range
            ("e", "f", &[0]),
        ];
        for (start, end, counts) in scans {
            let request = PbRangeScanRequest {
                start_inclusive: start.into(),
                end_exclusive: end.into(),
                end_inclusive: true,
                ..PbRangeScanRequest::default()
            };
            let bytes = request.encode_to_vec();
            let mut records = Vec::new();
            leader
                .scan_each(
                    &RangeScanRequestView::decode_view(&bytes).unwrap(),
                    async |record: &GetResponse| {
                        records.push(record.clone());
                        Ok(())
                    },
                )
                .await
                .unwrap();
            assert_eq!(records.len(), counts.iter().sum::<usize>());
            let mut records = records.into_iter();
            let expected: Vec<Vec<u8>> = counts
                .iter()
                .map(|count| {
                    let response = RangeScanResponse {
                        records: records.by_ref().take(*count).collect(),
                        end_inclusive: true,
                        ..RangeScanResponse::default()
                    };
                    response.encode_to_vec()
                })
                .collect();
            let (responses, status) = calls.call(&led, "RangeScan", &request).await;
            assert_eq!(status.code(), Code::Ok, "{}", status.message());
            assert!(responses == expected, "{start} to {end}");
        }
        drop(leader);
        led.close().await.unwrap();
    });
}

/// The messages of a List, encoded a key at a time, are the bytes of the
/// `ListResponse`s that Go's batcher builds. Not in the Go tests.
#[test]
fn test_public_rpc_server_list_messages() {
    simulate(async |env| {
        let led = lead(&env, &[Feature::FEATURE_RANGE_END_INCLUSIVE]).await;
        let leader = Rc::clone(&led);
        let calls = Calls::new(&env);
        // Each key counts for 1 KiB, with the 2 bytes of its length, and the
        // first one for a byte less
        let full = MAX_TOTAL_LIST_KEY_SIZE / 1024;
        let key = |i: usize| format!("a-{i:0digits$}", digits = if i == 0 { 1019 } else { 1020 });
        let records = (0..full + 3).map(|i| put(key(i), "v"));
        calls.call(&led, "Write", &puts(records.collect())).await;

        // The range of each list, whether its end is included, and the keys of
        // each of its messages
        let lists: [(String, String, bool, &[usize]); 4] = [
            // Full to the byte, then the rest
            (key(1), key(full + 2), true, &[full, 2]),
            // A byte short of full, so one more key, then nothing
            (key(0), key(full), true, &[full + 1]),
            // Nothing in the range
            ("b".into(), "c".into(), true, &[0]),
            // Without the end
            (key(1), key(full + 2), false, &[full, 1]),
        ];
        for (start, end, end_inclusive, counts) in lists {
            let request = PbListRequest {
                start_inclusive: start.into(),
                end_exclusive: end.into(),
                end_inclusive,
                ..PbListRequest::default()
            };
            let bytes = request.encode_to_vec();
            let mut keys = Vec::new();
            leader
                .list_each(
                    &ListRequestView::decode_view(&bytes).unwrap(),
                    async |key: &[u8]| {
                        keys.push(key.to_vec());
                        Ok(())
                    },
                )
                .await
                .unwrap();
            assert_eq!(keys.len(), counts.iter().sum::<usize>());
            let mut keys = keys.into_iter();
            let expected: Vec<Vec<u8>> = counts
                .iter()
                .map(|count| {
                    let response = ListResponse {
                        keys: keys.by_ref().take(*count).collect(),
                        end_inclusive,
                        ..ListResponse::default()
                    };
                    response.encode_to_vec()
                })
                .collect();
            let (responses, status) = calls.call(&led, "List", &request).await;
            assert_eq!(status.code(), Code::Ok, "{}", status.message());
            assert!(responses == expected, "{counts:?}");
        }
        drop(leader);
        led.close().await.unwrap();
    });
}

/// A read that fails at an operation of the disk, whichever it is, ends its call with the
/// failure, and the next one reads.
#[test]
fn test_public_rpc_server_reads_fail_with_the_disk() {
    let gets = ["k100", "k150"].map(get_value).to_vec();
    let read = message(&PbReadRequest {
        gets,
        ..PbReadRequest::default()
    });
    let list = message(&PbListRequest {
        start_inclusive: "k100".into(),
        end_exclusive: "k150".into(),
        ..PbListRequest::default()
    });
    let range_scan = message(&PbRangeScanRequest {
        start_inclusive: "k100".into(),
        end_exclusive: "k150".into(),
        ..PbRangeScanRequest::default()
    });
    for (method, request) in [("Read", read), ("List", list), ("RangeScan", range_scan)] {
        let mut failed = 0;
        for n in 1.. {
            let mut reached = false;
            simulate_once(async |env| {
                let (env, led) = lead_cold(env).await;
                let calls = Calls::new(&env);
                let ops = env.fs.ops();
                env.fs.fail_at(n);
                let status = calls.end_of(&led, method, &request).await;
                env.fs.stop_failing();
                reached = env.fs.ops() - ops >= n;
                let expected = if reached { Code::Unknown } else { Code::Ok };
                assert_eq!(status.code(), expected, "{method} {n}: {status}");
                let status = calls.end_of(&led, method, &request).await;
                assert_eq!(status.code(), Code::Ok, "{method} {n}: {status}");
                led.close().await.unwrap();
            });
            if !reached {
                break;
            }
            failed += 1;
        }
        assert!(failed > 0, "{method}");
    }
}

/// A client that goes away once it has a response, while the shard waits for
/// the credit of the next one, ends the call: both when a response fills up
/// during the read and with the last one.
#[test]
fn test_public_rpc_server_reads_end_when_the_client_goes_away() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new(&env);
        let large = vec![b'x'; MAX_TOTAL_READ_VALUE_SIZE];
        // Keys that take two full List responses, and more
        let keys: Vec<Vec<u8>> = many_keys()
            .into_iter()
            .chain(
                many_keys()
                    .into_iter()
                    .map(|key| [b"b".as_slice(), &key].concat()),
            )
            .collect();
        for chunk in keys.chunks(1000) {
            let writes = chunk.iter().map(|key| put(key, "v")).collect();
            calls.call(&led, "Write", &puts(writes)).await;
        }
        for key in ["x", "y"] {
            calls
                .call(&led, "Write", &puts(vec![put(key, &large)]))
                .await;
        }

        let read = |keys: &[&[u8]]| PbReadRequest {
            gets: keys
                .iter()
                .map(|key| GetRequest {
                    key: key.to_vec(),
                    include_value: true,
                    ..GetRequest::default()
                })
                .collect(),
            ..PbReadRequest::default()
        };
        let list = |end: &[u8]| PbListRequest {
            start_inclusive: b"a".to_vec(),
            end_exclusive: end.to_vec(),
            ..PbListRequest::default()
        };
        let range_scan = |end: &[u8]| PbRangeScanRequest {
            start_inclusive: b"a".to_vec(),
            end_exclusive: end.to_vec(),
            ..PbRangeScanRequest::default()
        };
        // The second response of each fills up during the read, or is the
        // last one
        let requests = [
            ("Read", message(&read(&[b"x", b"y", b"a"]))),
            ("Read", message(&read(&[b"x", b"a"]))),
            ("List", message(&list(b"c"))),
            ("List", message(&list(b"b"))),
            ("RangeScan", message(&range_scan(b"b"))),
            ("RangeScan", message(&range_scan(&keys[1500]))),
        ];
        for (method, request) in requests {
            let (caller, served) = calls.stream(&led, method, Some(request));
            let ToCaller::Message(_) = caller.next().await else {
                panic!("{method}: no response")
            };
            drop(caller);
            served.await;
        }

        // The shard still answers the next client
        let (responses, status) = calls.call(&led, "List", &list(&keys[1])).await;
        assert_eq!(status.code(), Code::Ok, "{}", status.message());
        assert_eq!(responses.len(), 1);
        led.close().await.unwrap();
    });
}

/// A read whose client is gone stops at its next message: one that is full, or the last one.
#[test]
fn test_public_rpc_server_read_client_gone() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new(&env);
        let keys = many_keys().iter().map(|key| put(key, "")).collect();
        let large = vec![b'x'; MAX_TOTAL_READ_VALUE_SIZE];
        for write in [keys, vec![put("b", "v")], vec![put("c", &large)]] {
            calls.call(&led, "Write", &puts(write)).await;
        }
        let (client, _requests, replies) = LocalClient::open(1);
        drop(client);
        let handlers = handlers(&env, ShardAssignmentsDispatcher::new());
        for key in ["b", "c"] {
            let request = message(&PbReadRequest {
                shard: Some(SHARD),
                gets: vec![get_value(key)],
                ..PbReadRequest::default()
            });
            let read = handlers.read(&request, &replies).await;
            assert_eq!(read.unwrap_err().code(), Code::Cancelled, "{key}");
        }
        for (start, end) in [("b", "c"), ("a", "b")] {
            let request = message(&PbListRequest {
                shard: Some(SHARD),
                start_inclusive: start.into(),
                end_exclusive: end.into(),
                ..PbListRequest::default()
            });
            let listed = handlers.list(&request, &replies).await;
            assert_eq!(listed.unwrap_err().code(), Code::Cancelled, "{start}");
        }
        for (start, end) in [("b", "c"), ("c", "d")] {
            let request = message(&PbRangeScanRequest {
                shard: Some(SHARD),
                start_inclusive: start.into(),
                end_exclusive: end.into(),
                ..PbRangeScanRequest::default()
            });
            let scanned = handlers.range_scan(&request, &replies).await;
            assert_eq!(scanned.unwrap_err().code(), Code::Cancelled, "{start}");
        }
        // From the first entry on
        let request = message(&NotificationsRequest {
            shard: SHARD,
            start_offset_exclusive: Some(-1),
            ..NotificationsRequest::default()
        });
        let sent = handlers.get_notifications(&request, &replies).await;
        assert_eq!(sent.unwrap_err().code(), Code::Cancelled);
        led.close().await.unwrap();
    });
}
