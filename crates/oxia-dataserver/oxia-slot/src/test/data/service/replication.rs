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

use buffa::Message;
use buffa::view::OwnedView;
use http::{HeaderMap, HeaderName, HeaderValue};
use oxia_error::{Code, ProtocolError, Status};
use oxia_proto::replication::{EntryId, TruncateRequest, TruncateResponse};
use oxia_rpc::headers::{
    METADATA_NAMESPACE, METADATA_SHARD_ID, METADATA_SPLIT_HASH_RANGE_MAX,
    METADATA_SPLIT_HASH_RANGE_MIN, METADATA_SPLIT_PARENT_HASH_RANGE_MAX,
    METADATA_SPLIT_PARENT_HASH_RANGE_MIN, METADATA_TERM,
};
use oxia_shard::replication::LocalClient;
use oxia_shard::tests::{Env, NAMESPACE, Sd, simulate};
use oxia_shard::{Leadership, Shard, ShardControl, ShardDirector};

use super::{Head, replicate, send_snapshot, truncate};

const REPLICATE: &str = "Replicate";
const SEND_SNAPSHOT: &str = "SendSnapshot";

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
                shard.close().await.unwrap();
            })
            .await;
        }
    }
}

#[compio::test]
async fn test_internal_truncate() {
    simulate(async |env| {
        let shard = env.shard(1);
        shard.open(NAMESPACE, None).await.unwrap();
        shard.new_term(NAMESPACE, Some(2), None).await.unwrap();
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
        let message = OwnedView::from_owned(&request).unwrap();
        let response = truncate(&*env.director, &message).await.unwrap();
        let response = TruncateResponse::decode_from_slice(&response).unwrap();
        assert_eq!(response.head_entry_id.offset, -1);

        // The follower truncates once, when it is fenced
        let status = truncate(&*env.director, &message).await.unwrap_err();
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidStatus)
        );
        shard.close().await.unwrap();

        // The leader of another term can't become the follower
        let led = lead(&env, 3, 1).await;
        let request = TruncateRequest {
            shard: 3,
            ..request
        };
        let message = OwnedView::from_owned(&request).unwrap();
        let status = truncate(&*env.director, &message).await.unwrap_err();
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidTerm)
        );
        led.close().await.unwrap();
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
            led.close().await.unwrap();
        })
        .await;
    }
}

/// A leader whose call finds that another one deleted the shard, which it was to open, hears that
/// this server isn't a member of it any more: it sends a snapshot next.
#[compio::test]
async fn test_internal_replication_calls_for_a_shard_that_is_not_here() {
    simulate(async |env| {
        let request = TruncateRequest {
            namespace: NAMESPACE.into(),
            shard: 1,
            term: 1,
            ..TruncateRequest::default()
        };
        let truncated = truncate(&*env.director, &OwnedView::from_owned(&request).unwrap()).await;
        let head = headers(&[
            (METADATA_NAMESPACE, NAMESPACE),
            (METADATA_SHARD_ID, "1"),
            (METADATA_TERM, "1"),
        ]);
        for status in [
            truncated.unwrap_err(),
            stream_with(&env, REPLICATE, &head).await,
            stream_with(&env, SEND_SNAPSHOT, &head).await,
        ] {
            assert_eq!(
                ProtocolError::from_status(&status),
                Some(ProtocolError::NodeIsNotMember),
                "{status}"
            );
        }
        env.director.get(1, None).unwrap_err();
    })
    .await;
}

/// A follower that refuses the stream of the leader of a former term ends
/// it.
#[compio::test]
async fn test_internal_replicate_fails_in_the_follower() {
    simulate(async |env| {
        let shard = env.shard(1);
        shard.open(NAMESPACE, None).await.unwrap();
        shard.new_term(NAMESPACE, Some(2), None).await.unwrap();
        let status = stream(&env, &shard, REPLICATE, &[]).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidTerm)
        );
        shard.close().await.unwrap();
    })
    .await;
}

/// A snapshot that the follower fails to install, here as it is closed, ends
/// the stream with the error of the follower.
#[compio::test]
async fn test_internal_send_snapshot_fails_in_the_follower() {
    simulate(async |env| {
        let shard = env.shard(1);
        shard.open(NAMESPACE, None).await.unwrap();
        shard.close().await.unwrap();
        let status = stream(&env, &shard, SEND_SNAPSHOT, &[]).await;
        assert_ne!(status.code(), Code::Ok, "{status:?}");
    })
    .await;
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

#[compio::test]
async fn test_internal_replication_streams_that_the_leader_ends() {
    for method in [REPLICATE, SEND_SNAPSHOT] {
        simulate(async |env| {
            let shard = env.shard(1);
            shard.open(NAMESPACE, None).await.unwrap();
            shard.new_term(NAMESPACE, Some(1), None).await.unwrap();
            let status = stream(&env, &shard, method, &[]).await;
            assert_eq!(status.code(), Code::Ok, "{method}: {status}");
            shard.close().await.unwrap();
        })
        .await;
    }
}

/// The shard `id`, which leads `term` alone.
async fn lead(env: &Env, id: i64, term: i64) -> Rc<Sd> {
    let led = env.shard(id);
    led.new_term(NAMESPACE, Some(term), None).await.unwrap();
    let leadership = Leadership {
        term,
        replication_factor: 1,
        ..Leadership::default()
    };
    led.become_leader(NAMESPACE, leadership).await.unwrap();
    led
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
    let (leader, requests, replies) = LocalClient::open(1);
    leader.finish().await;
    let served = match method {
        REPLICATE => replicate(&*env.director, headers, requests, replies).await,
        SEND_SNAPSHOT => send_snapshot(&*env.director, headers, requests, replies).await,
        method => unreachable!("{method} is not a stream"),
    };
    served.err().unwrap_or_else(|| Status::ok(""))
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
