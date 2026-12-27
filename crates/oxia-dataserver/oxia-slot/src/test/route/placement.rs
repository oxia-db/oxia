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

//! Which calls may have a shard assigned, and how a port finds the slot of a shard, on real slots of
//! grpc-compio, joined to a real ctl slot. A test holds the ctl slot to choose what happens before a
//! question of the data slot is answered.

use std::pin::pin;

use oxia_db::tests::poll_now;
use oxia_shard::tests::NAMESPACE;

use super::*;
use crate::tests::fixtures::{
    Start, TestData, delete_shard, find_slot, hold_ctl, on_data_slot, resolve, stop,
};

/// Of the methods for one shard, those that may have it assigned to a slot.
#[test]
fn test_may_assign_shard() {
    let coordination = "/replication.OxiaCoordination";
    let replication = "/replication.OxiaLogReplication";
    let client = "/io.oxia.proto.v1.OxiaClient";
    let former = "/io.streamnative.oxia.proto.OxiaClient";
    for (service, method, may_assign) in [
        (coordination, "NewTerm", true),
        (coordination, "BecomeLeader", true),
        (coordination, "DeleteShard", true),
        (coordination, "AddFollower", false),
        (coordination, "RemoveObserver", false),
        (coordination, "FreezeShard", false),
        (coordination, "GetStatus", false),
        (replication, "Truncate", true),
        (replication, "Replicate", true),
        (replication, "SendSnapshot", true),
        (client, "Write", false),
        (client, "WriteStream", false),
        (client, "Read", false),
        (client, "List", false),
        (client, "RangeScan", false),
        (client, "GetSequenceUpdates", false),
        (client, "GetNotifications", false),
        (client, "CreateSession", false),
        (client, "KeepAlive", false),
        (client, "CloseSession", false),
        (former, "Write", false),
    ] {
        let path = format!("{service}/{method}");
        assert_eq!(may_assign_shard(&path), may_assign, "{path}");
    }
}

/// Two calls for a new shard at once find the same slot. The shard is there once one of them has made it:
/// until then, each call asks the ctl slot, as it does again once the shard is deleted, and for a call
/// that makes none.
#[compio::test]
async fn test_shard_placement_asks_until_the_shard_is_made() {
    let check = async |slot_ctx: &SlotContext<TestData>| {
        let director = &slot_ctx.local().director;
        let placement = ShardPlacement::new(slot_ctx.clone());
        let open = |shard| resolve(&placement, shard, true);
        let recall = |shard: i64| placement.lookup(RouteKey::from(shard.cast_unsigned()));
        let here = Some(SlotId::new(0));

        let held = hold_ctl(slot_ctx).await;
        let (mut first, mut second) = (pin!(open(1).await), pin!(open(1).await));
        assert!(poll_now(first.as_mut()).is_pending());
        assert!(poll_now(second.as_mut()).is_pending());
        drop(held);
        assert_eq!((first.await, second.await), (here, here));
        assert!(director.get(1, None).is_err());
        assert_eq!(recall(1), Lookup::Miss);

        let made = director.get_or_create(1, NAMESPACE).unwrap();
        assert!(director.get_or_create(1, NAMESPACE).unwrap().is_same(&made));
        assert_eq!(recall(1), Lookup::Slot(SlotId::new(0)));

        delete_shard(slot_ctx, 1, -1).await;
        assert_eq!(recall(1), Lookup::Miss);
        for may_assign in [false, true] {
            assert_eq!(resolve(&placement, 1, may_assign).await.await, here);
            assert!(director.get(1, None).is_err());
        }
        // Another shard goes to the other slot, and leaves nothing here
        assert_eq!(open(2).await.await, Some(SlotId::new(1)));
        assert!(director.get(2, None).is_err());
    };
    on_data_slot(Start::Bound, check, stop).await;
}

/// A shard on another slot is remembered.
#[compio::test]
async fn test_shard_placement_remembers_the_other_slots() {
    let check = async |slot_ctx: &SlotContext<TestData>| {
        let placement = ShardPlacement::new(slot_ctx.clone());
        let open = |shard| resolve(&placement, shard, true);
        let recall = |shard: i64| placement.lookup(RouteKey::from(shard.cast_unsigned()));
        open(1).await.await;

        // It is here, and no call has made it yet
        assert_eq!(recall(1), Lookup::Miss);
        let director = &slot_ctx.local().director;
        director.get_or_create(1, NAMESPACE).unwrap();
        assert_eq!(recall(1), Lookup::Slot(SlotId::new(0)));
        assert_eq!(recall(2), Lookup::Miss);
        assert_eq!(open(2).await.await, Some(SlotId::new(1)));
        assert_eq!(recall(2), Lookup::Slot(SlotId::new(1)));
        assert!(slot_ctx.local().director.get(2, None).is_err());
        // Another port of the slot asks by itself
        let other = ShardPlacement::new(slot_ctx.clone());
        assert_eq!(other.lookup(RouteKey::from(2)), Lookup::Miss);
    };
    on_data_slot(Start::Bound, check, stop).await;
}

#[compio::test]
async fn test_shard_placement_without_a_slot() {
    let unbound = async |slot_ctx: &SlotContext<TestData>| {
        let found = find_slot(slot_ctx, 1, false);
        assert_eq!(found.await, None);
    };
    on_data_slot(Start::Unbound, unbound, stop).await;

    let check = async |slot_ctx: &SlotContext<TestData>| {
        let found = find_slot(slot_ctx, 1, false);
        assert_eq!(found.await, None);

        // The ctl slot stops, and loses the question
        let held = hold_ctl(slot_ctx).await;
        let placement = ShardPlacement::new(slot_ctx.clone());
        let mut call = pin!(resolve(&placement, 1, true).await);
        assert!(poll_now(call.as_mut()).is_pending());
        held.fail();
        assert_eq!(call.await, None);
    };
    on_data_slot(Start::Bound, check, async |ctl| {
        let failed = ctl.await.unwrap_err().to_string();
        assert!(failed.contains("slot ctl panicked"), "{failed}");
    })
    .await;
}
