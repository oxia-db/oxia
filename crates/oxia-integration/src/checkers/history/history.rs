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

//! The record of a scenario.

use super::cluster::{Bounds, ClusterEvent};
use super::operation::Operation;
use super::stream::{NotificationBatch, SequenceUpdate, Subscription};
use super::time::Time;

/// Everything a scenario recorded, which the checkers read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct History {
    /// Every call of every client, in any order.
    pub operations: Vec<Operation>,
    /// Every subscription of every client.
    pub subscriptions: Vec<Subscription>,
    /// Every batch of notifications, in the order each subscription
    /// delivered them.
    pub notifications: Vec<NotificationBatch>,
    /// Every sequence update, in the order each subscription delivered them.
    pub sequence_updates: Vec<SequenceUpdate>,
    /// What the harness did to the cluster and the clients.
    pub cluster: Vec<ClusterEvent>,
    /// When the faults were healed and every call had ended: an unknown write
    /// took effect before this time, or never. The reads after it are the
    /// final reads.
    pub quiesced: Time,
    /// The bounds of the scenario's network and shards.
    pub bounds: Bounds,
}
