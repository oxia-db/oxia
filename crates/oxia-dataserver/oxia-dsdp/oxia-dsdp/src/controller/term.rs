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

//! What moves a shard between terms and roles, and what the shard reports
//! back: the arguments and the results of the calls of the control plane to
//! a [`LeaderController`] or a [`FollowerController`], in the data plane's
//! own types. The control plane decodes the calls of the coordinator into
//! them, and encodes the results into its responses.
//!
//! [`LeaderController`]: crate::controller::lead::leader_controller::LeaderController
//! [`FollowerController`]: crate::controller::follow::follower_controller::FollowerController

use buffa::EnumValue;
use oxia_proto::io::oxia::proto::v1::{HashRange, Int32HashRange};
use oxia_proto::replication::{EntryId, Feature};

/// What the coordinator sets for a new term, beyond its number.
pub use oxia_db::TermConfig;

/// The statistics of a shard's database.
pub use oxia_db::Stats;

/// The role of a shard on this server, as Go's serving status.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    /// The shard has no term: its database recorded none, or it closed.
    NotMember,
    /// The shard is fenced in its term: it neither leads nor follows yet.
    Fenced,
    /// The shard follows the leader of its term.
    Follower,
    /// The shard leads its term.
    Leader,
}

/// Where the log of a shard ends once it is fenced in a new term, which the
/// coordinator elects the leader from.
#[derive(Clone, Debug, PartialEq)]
pub struct FencedHead {
    /// The last entry of the log, synced.
    pub head_entry_id: EntryId,
    /// The features that the database enabled.
    pub features_enabled: Vec<EnumValue<Feature>>,
    /// The offset up to which the entries are committed: those up to it, and
    /// up to the head, are. The leader doesn't truncate the shard below it.
    pub commit_offset: i64,
}

/// The term that a fenced shard leads, and its followers.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Leadership {
    /// The term, which must be the shard's.
    pub term: i64,
    /// How many members of the shard, the leader with them, hold each entry.
    pub replication_factor: u32,
    /// The followers that the leader attaches first, in this order.
    pub followers: Vec<FollowerHead>,
    /// The features that every member of the ensemble supports.
    pub features_supported: Vec<EnumValue<Feature>>,
}

/// A follower of a new leader, with the head of its log when it was fenced.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct FollowerHead {
    /// The name of the follower, its address.
    pub name: String,
    /// The last entry of its log.
    pub head_entry_id: EntryId,
    /// Its commit offset, if it reported one.
    pub commit_offset: Option<i64>,
}

/// A follower that joins the shard that leads its term.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct NewFollower {
    /// The term, which must be the shard's.
    pub term: i64,
    /// The follower, with the head of its log.
    pub head: FollowerHead,
    /// The features that the follower's binary supports, if the coordinator
    /// told them: the leader then refuses a follower without those that the
    /// shard requires.
    pub features_supported: Option<Vec<EnumValue<Feature>>>,
    /// The shard that the follower observes for, if it is an observer, which
    /// doesn't count for the quorum.
    pub observer: Option<Observer>,
}

/// What an observer, such as a member of a split child, observes for. Its
/// commit offset is that of the shard it observes for, which the leader
/// doesn't take.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Observer {
    /// The shard that the observer replicates into, or none for the leader's.
    pub target_shard: Option<i64>,
    /// The hash range that the observer keeps of the leader's records, for a
    /// split child.
    pub split_hash_range: Option<Int32HashRange>,
    /// The hash range of the shard that splits, which tells the observer the
    /// notifications that it delivers.
    pub split_parent_hash_range: Option<Int32HashRange>,
}

/// The hash range of a split child, whose member observes the parent for it, as the
/// streams of the parent say: the member keeps only its records of the parent's
/// snapshot and entries.
#[derive(Clone, Debug, PartialEq)]
pub struct SplitRange {
    /// The hash range of the child.
    pub hash_range: HashRange,
    /// The hash range of the parent, if the stream says it, which tells the child the
    /// notifications that it delivers.
    pub parent_hash_range: Option<HashRange>,
}

/// The status of a shard.
#[derive(Clone, Debug, PartialEq)]
pub struct ShardStatus {
    /// The term of the shard.
    pub term: i64,
    /// The role of the shard in its term.
    pub role: Role,
    /// The offset of the last entry of the log: appended by a follower, synced
    /// by a leader.
    pub head_offset: i64,
    /// The offset of the last entry committed.
    pub commit_offset: i64,
    /// The statistics of the database, which only a leader with a database
    /// reports.
    pub stats: Option<Stats>,
    /// The features pinned by the term, which only a leader reports.
    pub term_features: Option<Vec<EnumValue<Feature>>>,
}
