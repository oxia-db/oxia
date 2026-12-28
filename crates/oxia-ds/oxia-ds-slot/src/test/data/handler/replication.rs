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

use buffa::view::OwnedView;
use http::{HeaderName, HeaderValue};
use oxia_async::CancellationToken;
use oxia_ds_shard::tests::{Env, NAMESPACE, Sd, simulate};
use oxia_ds_shard::transport::GrpcReplicationProvider;
use oxia_ds_shard::{Director, Leadership, ShardControl};
use oxia_error::{Code, ProtocolError};
use oxia_proto::replication::{Append, LogEntry};
use oxia_proto::services::replication::oxia_log_replication_server::OxiaLogReplicationServer;
use oxia_rpc::headers::{
    METADATA_SPLIT_HASH_RANGE_MAX, METADATA_SPLIT_HASH_RANGE_MIN,
    METADATA_SPLIT_PARENT_HASH_RANGE_MAX, METADATA_SPLIT_PARENT_HASH_RANGE_MIN, METADATA_TERM,
};
use roble::sim::SimFs;

use super::*;
use crate::tests::fixtures::{Start, TestData, on_data_slot, stop};
use crate::tests::local::LocalServer;

const REPLICATE: &str = "/replication.OxiaLogReplication/Replicate";
const SEND_SNAPSHOT: &str = "/replication.OxiaLogReplication/SendSnapshot";

type Headers = &'static [(&'static str, &'static str)];

/// The headers of a stream tell the shard that it is for, and the range of the split child
/// that it observes for, if any.
#[test]
fn test_set_split_hash_range() {
    let shard = [
        (METADATA_SHARD_ID, "1"),
        (METADATA_NAMESPACE, "default"),
        (METADATA_TERM, "2"),
    ];
    let head = Head::read(&headers(&shard)).unwrap();
    assert_eq!(
        (head.shard, head.namespace.as_str(), head.term),
        (1, "default", 2)
    );
    assert_eq!(head.split, None);

    let split = [
        (METADATA_SPLIT_HASH_RANGE_MIN, "100"),
        (METADATA_SPLIT_HASH_RANGE_MAX, "200"),
    ];
    let head = Head::read(&headers(&[&shard[..], &split].concat())).unwrap();
    let range = head.split.unwrap();
    assert_eq!((range.hash_range.min, range.hash_range.max), (100, 200));
    assert_eq!(range.parent_hash_range, None);

    let parent = [
        (METADATA_SPLIT_PARENT_HASH_RANGE_MIN, "0"),
        (METADATA_SPLIT_PARENT_HASH_RANGE_MAX, "300"),
    ];
    let head = Head::read(&headers(&[&shard[..], &split, &parent].concat())).unwrap();
    let parent = head.split.unwrap().parent_hash_range.unwrap();
    assert_eq!((parent.min, parent.max), (0, 300));
}

#[compio::test]
async fn test_internal_replication_invalid_split_metadata() {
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
    for method in [REPLICATE, SEND_SNAPSHOT] {
        for (name, fields, message) in cases {
            simulate(async |env| {
                let shard = env.shard(1);
                let status = stream(&env, &shard, method, fields).await;
                assert!(
                    status.message().contains(message),
                    "{method} {name}: {status}"
                );
                shard.close().await;
            })
            .await;
        }
    }
}

#[compio::test]
async fn test_internal_truncate() {
    simulate(async |env| {
        let shard = env.shard(1);
        shard.open(None).await.unwrap();
        shard.new_term(Some(2), None).await.unwrap();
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
        let response = truncate(&env, &request).await.unwrap();
        let response = TruncateResponse::decode_from_slice(&response).unwrap();
        assert_eq!(response.head_entry_id.offset, -1);

        // The follower truncates once, when it is fenced
        let status = truncate(&env, &request).await.unwrap_err();
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidStatus)
        );
        shard.close().await;

        // The leader of another term can't become the follower
        let led = lead(&env, 3, 1).await;
        let request = TruncateRequest {
            shard: 3,
            ..request
        };
        let status = truncate(&env, &request).await.unwrap_err();
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidTerm)
        );
        led.close().await;
    })
    .await;
}

/// The leader has another entry than the member at offset 1, of an earlier term. The member drops its own, and
/// answers with the one before it, which has its own term: only the leader can tell if it has that entry too.
#[compio::test]
async fn test_internal_truncate_answers_with_the_last_entry() {
    simulate(async |env| {
        let head = |term, offset| EntryId {
            term,
            offset,
            ..EntryId::default()
        };
        let shard = env.shard(1);
        shard.open(None).await.unwrap();
        shard.new_term(Some(2), None).await.unwrap();
        let fields = [
            (METADATA_NAMESPACE, NAMESPACE),
            (METADATA_SHARD_ID, "1"),
            (METADATA_TERM, "2"),
        ];
        let service = OxiaLogReplicationServer::new(service(&env));
        let server = LocalServer::start(|mut server| server.add_service(service)).await;
        let leader = server
            .client()
            .open(REPLICATE, headers(&fields), None)
            .await;
        let leader = leader.unwrap();
        for (term, offset) in [(1, 0), (2, 1)] {
            let entry = LogEntry {
                term,
                offset,
                ..LogEntry::default()
            };
            let append = Append {
                term: 2,
                entry: entry.into(),
                commit_offset: -1,
                ..Append::default()
            };
            leader.send_message(append.encode_to_bytes()).await.unwrap();
            assert!(leader.message().await.unwrap().is_some());
        }
        drop(leader);

        shard.new_term(Some(3), None).await.unwrap();
        let request = TruncateRequest {
            namespace: NAMESPACE.into(),
            shard: 1,
            term: 3,
            head_entry_id: head(1, 1).into(),
            ..TruncateRequest::default()
        };
        let response = truncate(&env, &request).await.unwrap();
        let response = TruncateResponse::decode_from_slice(&response).unwrap();
        assert_eq!(*response.head_entry_id, head(1, 0));
        shard.close().await;
    })
    .await;
}

#[compio::test]
async fn test_internal_replicate_follower_error() {
    for method in [REPLICATE, SEND_SNAPSHOT] {
        simulate(async |env| {
            // The leader of another term can't become the follower
            let led = lead(&env, 1, 2).await;
            let status = stream(&env, &led, method, &[]).await;
            assert_eq!(
                ProtocolError::from_status(&status),
                Some(ProtocolError::InvalidTerm),
                "{method}"
            );
            led.close().await;
        })
        .await;
    }
}

/// Each call of a leader makes the shard that isn't here, in the namespace that it names, which it
/// needn't be a member of yet. One that names none that can be makes no shard.
#[compio::test]
async fn test_internal_replication_calls_make_the_shard() {
    simulate(async |env| {
        for method in ["Truncate", REPLICATE, SEND_SNAPSHOT] {
            for (namespace, makes_it) in [("../invalid", false), (NAMESPACE, true)] {
                let refused = match method {
                    "Truncate" => {
                        let request = TruncateRequest {
                            namespace: namespace.into(),
                            shard: 1,
                            term: 1,
                            ..TruncateRequest::default()
                        };
                        truncate(&env, &request).await.unwrap_err()
                    }
                    _ => {
                        let head = [
                            (METADATA_NAMESPACE, namespace),
                            (METADATA_SHARD_ID, "1"),
                            (METADATA_TERM, "1"),
                        ];
                        stream_with(&env, method, &headers(&head)).await
                    }
                };
                let is_invalid = refused.message().contains("invalid path");
                assert_eq!(is_invalid, !makes_it, "{method}: {refused}");
                assert_eq!(env.director.get(1).is_ok(), makes_it, "{method}");
            }
            env.director.get(1).unwrap().close().await;
            env.director.remove(1);
            env.director.assign(1);
        }
    })
    .await;
}

/// A follower that refuses the stream of the leader of a former term ends
/// it.
#[compio::test]
async fn test_internal_replicate_fails_in_the_follower() {
    simulate(async |env| {
        let shard = env.shard(1);
        shard.open(None).await.unwrap();
        shard.new_term(Some(2), None).await.unwrap();
        let status = stream(&env, &shard, REPLICATE, &[]).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidTerm)
        );
        shard.close().await;
    })
    .await;
}

/// A snapshot that the follower fails to install, here as it is closed, ends
/// the stream with the error of the follower.
#[compio::test]
async fn test_internal_send_snapshot_fails_in_the_follower() {
    simulate(async |env| {
        let shard = env.shard(1);
        shard.open(None).await.unwrap();
        shard.close().await;
        let status = stream(&env, &shard, SEND_SNAPSHOT, &[]).await;
        assert_ne!(status.code(), Code::Ok, "{status:?}");
    })
    .await;
}

/// A leader before v0.9.0 doesn't say its term: it can't lead a member here.
#[compio::test]
async fn test_internal_replicate_wants_the_term() {
    for method in [REPLICATE, SEND_SNAPSHOT] {
        simulate(async |env| {
            env.shard(1);
            let fields = [(METADATA_SHARD_ID, "1"), (METADATA_NAMESPACE, NAMESPACE)];
            let status = stream_with(&env, method, &headers(&fields)).await;
            assert_eq!(status.code(), Code::Unknown);
            let message = "Request must include 'term' metadata field";
            assert_eq!(status.message(), message);
        })
        .await;
    }
}

/// The namespace of a replication stream is a header that comes once.
#[compio::test]
async fn test_internal_replicate_namespace_header() {
    let cases: [(&[&str], &str); 2] = [
        (&[], "Request must include 'namespace' metadata field"),
        (
            &[NAMESPACE, NAMESPACE],
            "Request must include 'namespace' metadata field only once",
        ),
    ];
    for method in [REPLICATE, SEND_SNAPSHOT] {
        for (namespaces, message) in cases {
            simulate(async |env| {
                env.shard(1);
                let namespaces = namespaces.iter().map(|&name| (METADATA_NAMESPACE, name));
                let mut fields = vec![(METADATA_SHARD_ID, "1"), (METADATA_TERM, "1")];
                fields.extend(namespaces);
                let status = stream_with(&env, method, &headers(&fields)).await;
                assert_eq!(status.code(), Code::Unknown);
                assert_eq!(status.message(), message);
            })
            .await;
        }
    }
}

/// The follower ends them without an error. A snapshot that has no chunk has no answer either, which
/// the call must have.
#[compio::test]
async fn test_internal_replication_streams_that_the_leader_ends() {
    for (method, code, message) in [
        (REPLICATE, Code::Ok, ""),
        (
            SEND_SNAPSHOT,
            Code::Internal,
            "the handler sent no response",
        ),
    ] {
        simulate(async |env| {
            let shard = env.shard(1);
            shard.open(None).await.unwrap();
            shard.new_term(Some(1), None).await.unwrap();
            let status = stream(&env, &shard, method, &[]).await;
            assert_eq!(
                (status.code(), status.message()),
                (code, message),
                "{method}"
            );
            shard.close().await;
        })
        .await;
    }
}

/// The shard `id`, which leads `term` alone.
async fn lead(env: &Env, id: i64, term: i64) -> Sd {
    let led = env.shard(id);
    led.new_term(Some(term), None).await.unwrap();
    let leadership = Leadership {
        term,
        replication_factor: 1,
        ..Leadership::default()
    };
    led.lead(leadership).await.unwrap();
    led
}

/// The service of the calls to the shards of `env`.
fn service(env: &Env) -> ReplicationService<Director<SimFs, GrpcReplicationProvider>> {
    ReplicationService {
        director: Rc::clone(&env.director),
        tasks: Rc::new(Tasks::new(CancellationToken::new())),
    }
}

async fn truncate(env: &Env, request: &TruncateRequest) -> Result<Bytes, Status> {
    let request = Request::new(OwnedView::from_owned(request).unwrap());
    let truncated = service(env).truncate(request).await;
    truncated.map(Response::into_inner)
}

/// Serves a stream of `method` to `shard`, of the leader of term 1, with `fields` too in its
/// headers, which the leader ends at once: the status it ends with.
async fn stream(env: &Env, shard: &Sd, method: &str, fields: &[(&'static str, &str)]) -> Status {
    let id = shard.id().to_string();
    let head = [
        (METADATA_NAMESPACE, NAMESPACE),
        (METADATA_SHARD_ID, &id),
        (METADATA_TERM, "1"),
    ];
    let headers = headers(&[&head[..], fields].concat());
    stream_with(env, method, &headers).await
}

/// As [`stream`], with these `headers`.
async fn stream_with(env: &Env, method: &str, headers: &HeaderMap) -> Status {
    let service = OxiaLogReplicationServer::new(service(env));
    let server = LocalServer::start(|mut server| server.add_service(service)).await;
    let leader = server.client().open(method, headers.clone(), None).await;
    let leader = leader.unwrap();
    leader.close_send();
    loop {
        match leader.message().await {
            Ok(Some(_)) => {}
            Ok(None) => return Status::ok(""),
            Err(status) => return status,
        }
    }
}

/// The headers of `fields`, each of which comes as often as it is there.
fn headers(fields: &[(&'static str, &str)]) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for &(name, value) in fields {
        let value = HeaderValue::from_str(value).unwrap();
        headers.append(HeaderName::from_static(name), value);
    }
    headers
}

/// The service of a slot has the shards of the slot.
#[compio::test]
async fn test_replication_service_has_the_shards_of_its_slot() {
    let check = async |slot_ctx: &SlotContext<TestData>| {
        let service = ReplicationService::new(slot_ctx);
        assert!(Rc::ptr_eq(&service.director, &slot_ctx.local().director));
    };
    on_data_slot(Start::Bound, check, stop).await;
}
