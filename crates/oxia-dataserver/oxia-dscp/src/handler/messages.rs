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

//! The coordinator's messages to a shard in the data plane's types, and the
//! data plane's results in the coordinator's messages.

use buffa::EnumValue;
use oxia_dsdp::controller::term::{
    FencedHead, FollowerHead, Leadership, NewFollower, Observer, Role, ShardStatus, Stats,
    TermConfig,
};
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::__buffa::view::Int32HashRangeView;
use oxia_proto::io::oxia::proto::v1::Int32HashRange;
use oxia_proto::replication::__buffa::view::EntryIdView;
use oxia_proto::replication::{
    AddFollowerRequestView, BecomeLeaderRequestView, EntryId, GetStatusResponse, KeySortingType,
    NewTermOptionsView, NewTermResponse, ServingStatus, ShardStats, TermFeatures,
};

/// The encoder of the keys of `to_key_sorting`, or none for one that the data
/// server doesn't know, which leaves a database in its own.
#[must_use]
pub fn to_key_sorting(key_sorting: EnumValue<KeySortingType>) -> Option<Encoder> {
    match key_sorting.as_known() {
        Some(KeySortingType::NATURAL) => Some(Encoder::Natural),
        Some(KeySortingType::HIERARCHICAL) => Some(Encoder::Hierarchical),
        _ => None,
    }
}

pub(super) fn to_term_config(options: &NewTermOptionsView<'_>) -> TermConfig {
    TermConfig {
        notifications_enabled: options.enable_notifications,
        key_sorting: to_key_sorting(options.key_sorting),
        features: options.features.iter().copied().collect(),
    }
}

pub(super) fn to_new_term_response(head: FencedHead) -> NewTermResponse {
    NewTermResponse {
        head_entry_id: head.head_entry_id.into(),
        features_enabled: head.features_enabled,
        commit_offset: Some(head.commit_offset),
        ..NewTermResponse::default()
    }
}

pub(super) fn to_leadership(request: &BecomeLeaderRequestView<'_>) -> Leadership {
    Leadership {
        term: request.term,
        replication_factor: request.replication_factor,
        followers: request
            .follower_maps
            .iter_unique()
            .map(|(name, head_entry_id)| FollowerHead {
                name: (*name).to_owned(),
                head_entry_id: to_entry_id(head_entry_id),
                commit_offset: request.follower_commit_offsets.get(name).copied(),
            })
            .collect(),
        features_supported: request.features_supported.to_vec(),
    }
}

pub(super) fn to_new_follower(request: &AddFollowerRequestView<'_>) -> NewFollower {
    NewFollower {
        term: request.term,
        head: FollowerHead {
            name: String::from_utf8_lossy(request.follower_name).into_owned(),
            head_entry_id: request
                .follower_head_entry_id
                .as_option()
                .map(to_entry_id)
                .unwrap_or_default(),
            commit_offset: request.follower_commit_offset,
        },
        features_supported: request
            .follower_features
            .as_option()
            .map(|features| features.supported.to_vec()),
        observer: request.observer.then(|| Observer {
            target_shard: request.target_shard,
            split_hash_range: request.split_hash_range.as_option().map(to_hash_range),
            split_parent_hash_range: request
                .split_parent_hash_range
                .as_option()
                .map(to_hash_range),
        }),
    }
}

pub(super) fn to_get_status_response(status: ShardStatus) -> GetStatusResponse {
    GetStatusResponse {
        term: status.term,
        status: to_serving_status(status.role).into(),
        head_offset: status.head_offset,
        commit_offset: status.commit_offset,
        shard_stats: status.stats.map(to_shard_stats).into(),
        term_features: status
            .term_features
            .map(|features| TermFeatures {
                features,
                ..TermFeatures::default()
            })
            .into(),
        ..GetStatusResponse::default()
    }
}

fn to_serving_status(role: Role) -> ServingStatus {
    match role {
        Role::NotMember => ServingStatus::NOT_MEMBER,
        Role::Fenced => ServingStatus::FENCED,
        Role::Follower => ServingStatus::FOLLOWER,
        Role::Leader => ServingStatus::LEADER,
    }
}

fn to_shard_stats(stats: Stats) -> ShardStats {
    ShardStats {
        db_size_bytes: stats.db_size_bytes,
        read_ops_total: stats.read_ops_total,
        write_ops_total: stats.write_ops_total,
        split_filter_pending: stats.split_filter_pending,
        ..ShardStats::default()
    }
}

fn to_entry_id(view: &EntryIdView<'_>) -> EntryId {
    EntryId {
        term: view.term,
        offset: view.offset,
        ..EntryId::default()
    }
}

fn to_hash_range(view: &Int32HashRangeView<'_>) -> Int32HashRange {
    Int32HashRange {
        min_hash_inclusive: view.min_hash_inclusive,
        max_hash_inclusive: view.max_hash_inclusive,
        ..Int32HashRange::default()
    }
}

#[cfg(test)]
#[path = "../test/handler/messages.rs"]
mod tests;
