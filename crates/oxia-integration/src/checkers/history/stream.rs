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

//! What the streams of the servers delivered: notifications and sequence
//! updates.

use super::operation::{ClientId, ShardId};
use super::time::Time;

/// The id of a subscription, unique in a history.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SubscriptionId(pub u64);

/// One stream of a shard to a client, from its start to its end. A client
/// that resubscribes after a failure opens a new subscription.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Subscription {
    /// Unique in the history.
    pub id: SubscriptionId,
    /// The client that subscribed.
    pub client: ClientId,
    /// The shard that streams.
    pub shard: ShardId,
    /// The first offset the client asked for, if it gave one.
    pub start_offset: Option<i64>,
    /// When the client subscribed.
    pub started: Time,
    /// When the stream broke or the client closed it; `None` if it was open
    /// at the end of the history.
    pub ended: Option<Time>,
}

/// A batch of notifications, which a shard sends for one write batch of its
/// log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NotificationBatch {
    /// The subscription that delivered it.
    pub subscription: SubscriptionId,
    /// The offset of the write batch in the shard's log.
    pub offset: i64,
    /// When the client received it.
    pub received: Time,
    /// The notifications, in the order the batch holds them.
    pub notifications: Vec<Notification>,
}

/// A notification of a key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Notification {
    /// The key; the start of the range for [`NotificationKind::RangeDeleted`].
    pub key: String,
    /// What happened to it.
    pub kind: NotificationKind,
}

/// What a notification says happened.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NotificationKind {
    /// A put wrote a record with no earlier modification.
    Created {
        /// The version id of the record.
        version_id: i64,
    },
    /// A put wrote a record that it modified.
    Modified {
        /// The version id of the record.
        version_id: i64,
    },
    /// A delete, or the end of its session, removed the record.
    Deleted,
    /// A delete-range removed the records in `[key, end)`.
    RangeDeleted {
        /// The end of the range, excluded.
        end: String,
    },
}

/// A key that a sequence-updates stream delivered: the last key of the
/// sequence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SequenceUpdate {
    /// The subscription that delivered it.
    pub subscription: SubscriptionId,
    /// The prefix of the sequence.
    pub prefix: String,
    /// The partition key of the sequence.
    pub partition_key: String,
    /// The key.
    pub key: String,
    /// When the client received it.
    pub received: Time,
}
