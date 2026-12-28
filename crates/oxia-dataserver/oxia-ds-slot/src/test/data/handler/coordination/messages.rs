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

//! What each field of the messages of the coordinator is for the shard, and of its answers for the
//! coordinator.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use buffa::{EnumValue, Message};
use bytes::Bytes;
use grpc_compio::{Response, Status};
use oxia_ds_key::compare::Encoder;
use oxia_ds_shard::{
    FencedHead, FollowerHead, Leadership, NewFollower, NewTermConfig, Observer, Role, ShardStatus,
    Stats,
};
use oxia_proto::io::oxia::proto::v1::Int32HashRange;
use oxia_proto::replication::{
    AddFollowerRequest, BecomeLeaderRequest, EntryId, Feature, FollowerFeatures, GetStatusResponse,
    KeySortingType, NewTermOptions, NewTermRequest, NewTermResponse, ServingStatus,
};
use oxia_proto::services::replication::oxia_coordination_server::OxiaCoordination;

use super::fake::{FakeService, FakeShard, with_fake_shard};
use super::fixtures::request;

fn entry(term: i64, offset: i64) -> EntryId {
    EntryId {
        term,
        offset,
        ..EntryId::default()
    }
}

fn range(min: u32, max: u32) -> Int32HashRange {
    Int32HashRange {
        min_hash_inclusive: min,
        max_hash_inclusive: max,
        ..Int32HashRange::default()
    }
}

/// A key sorting that isn't set, or that this server doesn't know, leaves a database in its own.
#[compio::test]
async fn test_new_term_config_key_sorting() {
    let cases = [
        (
            EnumValue::from(KeySortingType::NATURAL),
            Some(Encoder::Natural),
        ),
        (
            EnumValue::from(KeySortingType::HIERARCHICAL),
            Some(Encoder::Hierarchical),
        ),
        (EnumValue::from(KeySortingType::UNKNOWN), None),
        (EnumValue::from(7), None),
    ];
    for (key_sorting, expected) in cases {
        let options = NewTermOptions {
            key_sorting,
            ..NewTermOptions::default()
        };
        let config = config_of(options).await;
        assert_eq!(config.key_sorting, expected, "{key_sorting:?}");
    }
}

#[compio::test]
async fn test_new_term_config() {
    let options = NewTermOptions {
        enable_notifications: true,
        key_sorting: KeySortingType::NATURAL.into(),
        features: [5, 1, 999].map(EnumValue::from).to_vec(),
        ..NewTermOptions::default()
    };
    let config = config_of(options).await;
    assert_eq!(
        config,
        NewTermConfig {
            notifications_enabled: true,
            key_sorting: Some(Encoder::Natural),
            features: [5, 1, 999].map(EnumValue::from).to_vec(),
        }
    );

    let config = config_of(NewTermOptions::default()).await;
    assert_eq!(config, NewTermConfig::default());
}

#[compio::test]
async fn test_new_term_response() {
    let head = FencedHead {
        term: 3,
        head_entry_id: entry(2, 9),
        features_enabled: vec![Feature::FEATURE_DB_CHECKSUM.into()],
        commit_offset: -1,
    };
    let response = answer_of(async move |service, shard| {
        shard.head.replace(Some(head.clone()));
        service.new_term(request(&[])).await
    });
    let response = NewTermResponse::decode_from_slice(&response.await).unwrap();
    assert_eq!(
        response,
        NewTermResponse {
            head_entry_id: entry(2, 9).into(),
            features_enabled: vec![Feature::FEATURE_DB_CHECKSUM.into()],
            commit_offset: Some(-1),
            ..NewTermResponse::default()
        }
    );
}

#[compio::test]
async fn test_leadership() {
    let message = |follower: &str, head: EntryId, commit_offset: Option<i64>| BecomeLeaderRequest {
        term: 3,
        replication_factor: 3,
        follower_maps: BTreeMap::from([(follower.to_owned(), head)]),
        follower_commit_offsets: commit_offset
            .map(|offset| BTreeMap::from([(follower.to_owned(), offset)]))
            .unwrap_or_default(),
        features_supported: vec![Feature::FEATURE_DB_CHECKSUM.into(), EnumValue::from(999)],
        ..BecomeLeaderRequest::default()
    };
    let mut bytes = message("f1", entry(1, 4), Some(4)).encode_to_vec();
    bytes.extend(message("f2", entry(1, 7), None).encode_to_vec());
    bytes.extend(message("f1", entry(2, 9), Some(8)).encode_to_vec());
    let given = given_by(async move |service, shard| {
        service.become_leader(request(&bytes)).await.unwrap();
        shard.leadership.take()
    });
    let leadership = given.await;
    assert_eq!(
        leadership,
        Leadership {
            term: 3,
            replication_factor: 3,
            followers: vec![
                FollowerHead {
                    name: "f2".to_owned(),
                    head_entry_id: entry(1, 7),
                    commit_offset: None,
                },
                FollowerHead {
                    name: "f1".to_owned(),
                    head_entry_id: entry(2, 9),
                    commit_offset: Some(8),
                },
            ],
            features_supported: [Feature::FEATURE_DB_CHECKSUM.into(), EnumValue::from(999)]
                .repeat(3),
        }
    );
}

#[compio::test]
async fn test_new_follower() {
    let request = AddFollowerRequest {
        term: 4,
        follower_name: b"f1".to_vec(),
        follower_head_entry_id: entry(3, 12).into(),
        follower_commit_offset: Some(11),
        follower_features: FollowerFeatures {
            supported: vec![Feature::FEATURE_DB_CHECKSUM.into()],
            ..FollowerFeatures::default()
        }
        .into(),
        target_shard: Some(7),
        split_hash_range: range(0, 10).into(),
        ..AddFollowerRequest::default()
    };
    let bytes = request.encode_to_vec();
    let follower = follower_of(bytes).await;
    assert_eq!(
        follower,
        NewFollower {
            term: 4,
            head: FollowerHead {
                name: "f1".to_owned(),
                head_entry_id: entry(3, 12),
                commit_offset: Some(11),
            },
            features_supported: Some(vec![Feature::FEATURE_DB_CHECKSUM.into()]),
            observer: None,
        }
    );

    let request = AddFollowerRequest {
        term: 4,
        follower_name: b"child\xff".to_vec(),
        observer: true,
        target_shard: Some(7),
        split_hash_range: range(0, 10).into(),
        split_parent_hash_range: range(0, 20).into(),
        follower_features: FollowerFeatures::default().into(),
        ..AddFollowerRequest::default()
    };
    let bytes = request.encode_to_vec();
    let follower = follower_of(bytes).await;
    assert_eq!(
        follower,
        NewFollower {
            term: 4,
            head: FollowerHead {
                name: "child\u{fffd}".to_owned(),
                head_entry_id: entry(0, 0),
                commit_offset: None,
            },
            features_supported: Some(Vec::new()),
            observer: Some(Observer {
                target_shard: Some(7),
                split_hash_range: Some(range(0, 10)),
                split_parent_hash_range: Some(range(0, 20)),
            }),
        }
    );

    let bytes = AddFollowerRequest {
        observer: true,
        ..AddFollowerRequest::default()
    }
    .encode_to_vec();
    let follower = follower_of(bytes).await;
    assert_eq!(follower.features_supported, None);
    assert_eq!(follower.observer, Some(Observer::default()));
}

#[compio::test]
async fn test_get_status_response() {
    let roles = [
        (Role::NotMember, ServingStatus::NOT_MEMBER),
        (Role::Fenced, ServingStatus::FENCED),
        (Role::Follower, ServingStatus::FOLLOWER),
        (Role::Leader, ServingStatus::LEADER),
    ];
    for (role, status) in roles {
        let response = status_of(ShardStatus {
            term: 2,
            role,
            head_offset: 5,
            commit_offset: 4,
            stats: None,
            term_features: None,
        })
        .await;
        assert_eq!(
            response,
            GetStatusResponse {
                term: 2,
                status: status.into(),
                head_offset: 5,
                commit_offset: 4,
                ..GetStatusResponse::default()
            },
            "{role:?}"
        );
    }

    let response = status_of(ShardStatus {
        term: 2,
        role: Role::Leader,
        head_offset: 5,
        commit_offset: 4,
        stats: Some(Stats {
            db_size_bytes: 100,
            read_ops_total: 3,
            write_ops_total: 6,
            split_filter_pending: true,
        }),
        term_features: Some(Vec::new()),
    })
    .await;
    let stats = response.shard_stats.as_option().unwrap();
    assert_eq!(
        (
            stats.db_size_bytes,
            stats.read_ops_total,
            stats.write_ops_total,
            stats.split_filter_pending
        ),
        (100, 3, 6, true)
    );
    assert!(response.term_features.as_option().is_some());
    assert!(response.term_features.features.is_empty());

    let response = status_of(ShardStatus {
        term: 2,
        role: Role::Leader,
        head_offset: 5,
        commit_offset: 4,
        stats: None,
        term_features: Some(vec![Feature::FEATURE_DB_CHECKSUM.into()]),
    })
    .await;
    assert!(response.shard_stats.as_option().is_none());
    assert_eq!(
        response.term_features.features,
        vec![EnumValue::from(Feature::FEATURE_DB_CHECKSUM)]
    );
}

/// What a call of `call` gives the shard.
async fn given_by<T: Send + 'static>(
    call: impl AsyncFn(&FakeService, &FakeShard) -> Option<T> + Send + Sync + 'static,
) -> T {
    let given = Arc::new(Mutex::new(None));
    let kept = Arc::clone(&given);
    with_fake_shard(async move |service, shard| {
        let given = call(service, shard).await;
        *kept.lock().unwrap() = given;
    })
    .await;
    given.lock().unwrap().take().unwrap()
}

/// The response of `call`.
async fn answer_of(
    call: impl AsyncFn(&FakeService, &FakeShard) -> Result<Response<Bytes>, Status>
    + Send
    + Sync
    + 'static,
) -> Bytes {
    given_by(async move |service, shard| call(service, shard).await.ok())
        .await
        .into_inner()
}

/// The configuration that a `NewTerm` with `options` gives the shard.
async fn config_of(options: NewTermOptions) -> NewTermConfig {
    let new_term = NewTermRequest {
        options: options.into(),
        ..NewTermRequest::default()
    };
    let bytes = new_term.encode_to_vec();
    let given = given_by(async move |service, shard| {
        // The shard has no head to answer with
        service.new_term(request(&bytes)).await.unwrap_err();
        shard.config.take()
    });
    given.await
}

/// The follower that an `AddFollower` with the message `bytes` gives the shard.
async fn follower_of(bytes: Vec<u8>) -> NewFollower {
    let given = given_by(async move |service, shard| {
        service.add_follower(request(&bytes)).await.unwrap();
        shard.follower.take()
    });
    given.await
}

/// The answer to `GetStatus` of a shard with `status`.
async fn status_of(status: ShardStatus) -> GetStatusResponse {
    let response = answer_of(async move |service, shard| {
        shard.status.replace(Some(status.clone()));
        service.get_status(request(&[])).await
    });
    GetStatusResponse::decode_from_slice(&response.await).unwrap()
}
