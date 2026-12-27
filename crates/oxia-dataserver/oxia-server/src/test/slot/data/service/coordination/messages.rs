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

use std::collections::BTreeMap;

use buffa::{EnumValue, Message, MessageView};
use oxia_key::compare::Encoder;
use oxia_proto::replication::{
    AddFollowerRequest, BecomeLeaderRequest, Feature, FollowerFeatures, KeySortingType,
    NewTermOptions,
};

use crate::slot::data::service::coordination::*;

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
#[test]
fn test_new_term_config_key_sorting() {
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
        let bytes = options.encode_to_vec();
        let config = new_term_config(&NewTermOptionsView::decode_view(&bytes).unwrap());
        assert_eq!(config.key_sorting, expected, "{key_sorting:?}");
    }
}

#[test]
fn test_new_term_config() {
    let options = NewTermOptions {
        enable_notifications: true,
        key_sorting: KeySortingType::NATURAL.into(),
        features: [5, 1, 999].map(EnumValue::from).to_vec(),
        ..NewTermOptions::default()
    };
    let bytes = options.encode_to_vec();
    let config = new_term_config(&NewTermOptionsView::decode_view(&bytes).unwrap());
    assert_eq!(
        config,
        NewTermConfig {
            notifications_enabled: true,
            key_sorting: Some(Encoder::Natural),
            features: [5, 1, 999].map(EnumValue::from).to_vec(),
        }
    );

    let bytes = NewTermOptions::default().encode_to_vec();
    let config = new_term_config(&NewTermOptionsView::decode_view(&bytes).unwrap());
    assert_eq!(config, NewTermConfig::default());
}

#[test]
fn test_new_term_response() {
    let response = new_term_response(FencedHead {
        term: 3,
        head_entry_id: entry(2, 9),
        features_enabled: vec![Feature::FEATURE_DB_CHECKSUM.into()],
        commit_offset: -1,
    });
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

#[test]
fn test_leadership() {
    let request = |follower: &str, head: EntryId, commit_offset: Option<i64>| BecomeLeaderRequest {
        term: 3,
        replication_factor: 3,
        follower_maps: BTreeMap::from([(follower.to_owned(), head)]),
        follower_commit_offsets: commit_offset
            .map(|offset| BTreeMap::from([(follower.to_owned(), offset)]))
            .unwrap_or_default(),
        features_supported: vec![Feature::FEATURE_DB_CHECKSUM.into(), EnumValue::from(999)],
        ..BecomeLeaderRequest::default()
    };
    let mut bytes = request("f1", entry(1, 4), Some(4)).encode_to_vec();
    bytes.extend(request("f2", entry(1, 7), None).encode_to_vec());
    bytes.extend(request("f1", entry(2, 9), Some(8)).encode_to_vec());
    let leadership = leadership(&BecomeLeaderRequestView::decode_view(&bytes).unwrap());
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

#[test]
fn test_new_follower() {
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
    let follower = new_follower(&AddFollowerRequestView::decode_view(&bytes).unwrap());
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
    let follower = new_follower(&AddFollowerRequestView::decode_view(&bytes).unwrap());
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
    let follower = new_follower(&AddFollowerRequestView::decode_view(&bytes).unwrap());
    assert_eq!(follower.features_supported, None);
    assert_eq!(follower.observer, Some(Observer::default()));
}

#[test]
fn test_get_status_response() {
    let roles = [
        (Role::NotMember, ServingStatus::NOT_MEMBER),
        (Role::Fenced, ServingStatus::FENCED),
        (Role::Follower, ServingStatus::FOLLOWER),
        (Role::Leader, ServingStatus::LEADER),
    ];
    for (role, status) in roles {
        let response = get_status_response(ShardStatus {
            term: 2,
            role,
            head_offset: 5,
            commit_offset: 4,
            stats: None,
            term_features: None,
        });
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

    let response = get_status_response(ShardStatus {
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
    });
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

    let response = get_status_response(ShardStatus {
        term: 2,
        role: Role::Leader,
        head_offset: 5,
        commit_offset: 4,
        stats: None,
        term_features: Some(vec![Feature::FEATURE_DB_CHECKSUM.into()]),
    });
    assert!(response.shard_stats.as_option().is_none());
    assert_eq!(
        response.term_features.features,
        vec![EnumValue::from(Feature::FEATURE_DB_CHECKSUM)]
    );
}
