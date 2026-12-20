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
use http::HeaderMap;
use oxia_common::constant::{
    METADATA_NAMESPACE, METADATA_SPLIT_HASH_RANGE_MAX, METADATA_SPLIT_HASH_RANGE_MIN,
    METADATA_SPLIT_PARENT_HASH_RANGE_MAX, METADATA_SPLIT_PARENT_HASH_RANGE_MIN, ProtocolError,
};
use oxia_common::rpc::grpc::Code;
use oxia_proto::replication::{EntryId, TruncateRequest, TruncateResponse};

use super::fixtures::{
    Headers, NAMESPACE, NEW_TERM, REPLICATE, SEND_SNAPSHOT, TRUNCATE, new_term, simulate,
};
use crate::internal_rpc_server::internal_rpc_server::set_split_hash_range;
use crate::internal_rpc_server::serve;
use crate::router::method::{Port, find};
use crate::router::stream::{Open, ToCaller};

#[test]
fn test_internal_replication_invalid_split_metadata() {
    let cases: [(&str, Headers, &str); 2] = [
        (
            "invalid split hash range",
            &[
                (METADATA_SPLIT_HASH_RANGE_MIN, "200"),
                (METADATA_SPLIT_HASH_RANGE_MAX, "100"),
            ],
            "invalid split hash range",
        ),
        (
            "invalid split parent hash range",
            &[
                (METADATA_SPLIT_HASH_RANGE_MIN, "100"),
                (METADATA_SPLIT_HASH_RANGE_MAX, "200"),
                (METADATA_SPLIT_PARENT_HASH_RANGE_MIN, "300"),
                (METADATA_SPLIT_PARENT_HASH_RANGE_MAX, "0"),
            ],
            "invalid split parent hash range",
        ),
    ];
    for path in [REPLICATE, SEND_SNAPSHOT] {
        for (name, headers, message) in cases {
            simulate(async |env| {
                let director = env.shard(1);
                let (_, status) = env.stream(&director, path, headers).await;
                assert!(
                    status.message().contains(message),
                    "{path} {name}: {status}"
                );
                director.follower().unwrap().close().await.unwrap();
            });
        }
    }
}

#[test]
fn test_set_split_hash_range() {
    simulate(async |env| {
        let director = env.shard(1);
        let follower = director
            .get_or_create_follower(NAMESPACE, 2, None)
            .await
            .unwrap();
        let headers = [
            (METADATA_SPLIT_HASH_RANGE_MIN, "100"),
            (METADATA_SPLIT_HASH_RANGE_MAX, "200"),
            (METADATA_SPLIT_PARENT_HASH_RANGE_MIN, "0"),
            (METADATA_SPLIT_PARENT_HASH_RANGE_MAX, "300"),
        ];
        let (_caller, end) = env.open(&director, REPLICATE, &headers);
        set_split_hash_range(&follower, &end, 2).await.unwrap();
        let (range, parent) = follower.split_hash_ranges();
        assert_eq!(range.map(|r| (r.min, r.max)), Some((100, 200)));
        assert_eq!(parent.map(|r| (r.min, r.max)), Some((0, 300)));

        let other = env.shard(2);
        let follower = other
            .get_or_create_follower(NAMESPACE, 2, None)
            .await
            .unwrap();
        let (_caller, end) = env.open(&other, REPLICATE, &[]);
        set_split_hash_range(&follower, &end, 2).await.unwrap();
        assert_eq!(follower.split_hash_ranges(), (None, None));
        for director in [director, other] {
            director.follower().unwrap().close().await.unwrap();
        }
    });
}

#[test]
fn test_internal_truncate() {
    simulate(async |env| {
        let director = env.shard(1);
        director
            .get_or_create_follower(NAMESPACE, 2, None)
            .await
            .unwrap();
        env.call(&director, NEW_TERM, &new_term(1, 2)).await;
        let request = TruncateRequest {
            namespace: NAMESPACE.into(),
            shard: 1,
            term: 2,
            head_entry_id: EntryId {
                term: -1,
                offset: -1,
                ..EntryId::default()
            }
            .into(),
            ..TruncateRequest::default()
        };
        let (response, status) = env.call(&director, TRUNCATE, &request).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        let response = TruncateResponse::decode_from_slice(&response.unwrap()).unwrap();
        assert_eq!(response.head_entry_id.offset, -1);

        // The follower truncates once, when it is fenced
        let (_, status) = env.call(&director, TRUNCATE, &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidStatus)
        );
        director.follower().unwrap().close().await.unwrap();

        // The leader of another term can't become the follower
        let leader = env.leader(3, 1).await;
        let request = TruncateRequest {
            shard: 3,
            ..request
        };
        let (_, status) = env.call(&leader, TRUNCATE, &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidTerm)
        );
        leader.leader().unwrap().close().await.unwrap();
    });
}

#[test]
fn test_internal_replicate_follower_error() {
    for path in [REPLICATE, SEND_SNAPSHOT] {
        simulate(async |env| {
            // The leader of another term can't become the follower
            let director = env.leader(1, 2).await;
            let (_, status) = env.stream(&director, path, &[]).await;
            assert_eq!(
                ProtocolError::from_status(&status),
                Some(ProtocolError::InvalidTerm),
                "{path}"
            );
            director.leader().unwrap().close().await.unwrap();
        });
    }
}

/// A follower that refuses the stream of the leader of a former term ends
/// it.
#[test]
fn test_internal_replicate_fails_in_the_follower() {
    simulate(async |env| {
        let director = env.shard(1);
        director
            .get_or_create_follower(NAMESPACE, 2, None)
            .await
            .unwrap();
        env.call(&director, NEW_TERM, &new_term(1, 2)).await;
        let (_, status) = env.stream(&director, REPLICATE, &[]).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidTerm)
        );
        director.follower().unwrap().close().await.unwrap();
    });
}

/// A snapshot that the follower fails to install, here as it is closed, ends
/// the stream with the error of the follower.
#[test]
fn test_internal_send_snapshot_fails_in_the_follower() {
    simulate(async |env| {
        let director = env.shard(1);
        let follower = director
            .get_or_create_follower(NAMESPACE, 1, None)
            .await
            .unwrap();
        follower.close().await.unwrap();
        let (_, status) = env.stream(&director, SEND_SNAPSHOT, &[]).await;
        assert_ne!(status.code(), Code::Ok, "{status:?}");
    });
}

/// The namespace of a replication stream is a header that comes once.
#[test]
fn test_internal_replicate_namespace_header() {
    let cases: [(&[&str], &str); 2] = [
        (&[], "Request must include 'namespace' metadata field"),
        (
            &[NAMESPACE, NAMESPACE],
            "Request must include 'namespace' metadata field only once",
        ),
    ];
    for path in [REPLICATE, SEND_SNAPSHOT] {
        for (namespaces, message) in cases {
            simulate(async |env| {
                let director = env.shard(1);
                let mut metadata = HeaderMap::new();
                for namespace in namespaces {
                    metadata.append(METADATA_NAMESPACE, namespace.parse().unwrap());
                }
                let head = Open {
                    method: find(Port::Internal, path).unwrap(),
                    shard: 1,
                    term: Some(1),
                    metadata,
                    deadline: None,
                };
                let (caller, end) = env.streams.open_here(head, None);
                serve(&director, end).await;
                let ToCaller::Close(status) = caller.next().await else {
                    panic!("the stream got a response")
                };
                assert_eq!(status.code(), Code::Unknown);
                assert_eq!(status.message(), message);
            });
        }
    }
}

#[test]
fn test_internal_replication_streams_that_the_leader_ends() {
    for path in [REPLICATE, SEND_SNAPSHOT] {
        simulate(async |env| {
            let director = env.shard(1);
            director
                .get_or_create_follower(NAMESPACE, 1, None)
                .await
                .unwrap();
            env.call(&director, NEW_TERM, &new_term(1, 1)).await;
            let (_, status) = env.stream(&director, path, &[]).await;
            assert_eq!(status.code(), Code::Ok, "{path}: {status}");
            director.follower().unwrap().close().await.unwrap();
        });
    }
}
