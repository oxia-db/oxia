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
use oxia_common::constant::ProtocolError;
use oxia_common::rpc::grpc::Code;
use oxia_proto::io::oxia::proto::v1::{
    GetRequest, ListRequest as PbListRequest, ListResponse, RangeScanRequest as PbRangeScanRequest,
    RangeScanResponse, ReadRequest as PbReadRequest, ReadResponse,
};
use oxia_proto::replication::Feature;

use super::fixtures::{Calls, expected_keys, lead, many_keys};
use crate::controller::shards_director::tests::simulate;
use crate::db::tests::{put, puts};
use crate::public_rpc_server::reads::{MAX_TOTAL_READ_VALUE_SIZE, MAX_TOTAL_SCAN_BATCH_COUNT};
use crate::router::shards::Shard;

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

        led.leader().unwrap().close().await.unwrap();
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

        led.leader().unwrap().close().await.unwrap();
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

        led.leader().unwrap().close().await.unwrap();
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
#[cfg_attr(compio_sim, ignore = "sim: asserts what varies across seeds")]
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
