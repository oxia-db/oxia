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
//! question of the data slot is answered, and leaves the task that asks alone to choose what happens
//! before it reads the answer.

use std::pin::pin;

use oxia_db::tests::poll_now;
use oxia_shard::ShardControl;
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

/// What a slot does with an answer that is old by the time that it reads it.
#[compio::test]
async fn test_shard_placement_races() {
    let check = async |slot_ctx: &SlotContext<TestData>| {
        let director = slot_ctx.local().director();
        let placement = ShardPlacement::new(slot_ctx.clone());
        let open = |shard| resolve(&placement, shard, true);
        let (here, there) = (Some(SlotId::new(0)), Some(SlotId::new(1)));

        // Two calls open the shard: the second finds the one that the first made
        let held = hold_ctl(slot_ctx).await;
        let (mut first, mut second) = (pin!(open(1).await), pin!(open(1).await));
        assert!(poll_now(first.as_mut()).is_pending());
        assert!(poll_now(second.as_mut()).is_pending());
        drop(held);
        assert_eq!(first.await, here);
        let made = director.get(1, None).unwrap();
        made.new_term(NAMESPACE, Some(1), None).await.unwrap();
        assert_eq!(second.await, here);
        assert!(Rc::ptr_eq(&director.get(1, None).unwrap(), &made));
        assert_eq!(made.get_status().await.unwrap().term, 1);

        // The shard was deleted since the answer: the call makes it again
        let held = hold_ctl(slot_ctx).await;
        let mut late = pin!(open(1).await);
        assert!(poll_now(late.as_mut()).is_pending());
        drop(held);
        delete_shard(slot_ctx, 1, 1).await;
        assert!(director.get(1, None).is_err());
        assert_eq!(late.await, here);
        assert!(!Rc::ptr_eq(&director.get(1, None).unwrap(), &made));

        // It was, and the ctl slot, which has answered the call, doesn't know it yet
        let held = hold_ctl(slot_ctx).await;
        let mut late = pin!(open(1).await);
        assert!(poll_now(late.as_mut()).is_pending());
        drop(held);
        let held = hold_ctl(slot_ctx).await;
        let deleted = director.get(1, None).unwrap();
        delete_shard(slot_ctx, 1, -1).await;
        assert_eq!(late.await, here);
        assert!(!Rc::ptr_eq(&director.get(1, None).unwrap(), &deleted));
        drop(held);

        // Another shard was, and the call opens its own all the same
        let held = hold_ctl(slot_ctx).await;
        let mut late = pin!(open(3).await);
        assert!(poll_now(late.as_mut()).is_pending());
        drop(held);
        delete_shard(slot_ctx, 1, -1).await;
        assert_eq!(late.await, here);
        assert!(director.get(3, None).is_ok());

        // The shard is placed here, and a call that opens nothing doesn't make it
        assert_eq!(ask(slot_ctx, 4, true).await, there);
        assert_eq!(ask(slot_ctx, 5, true).await, here);
        let found = find_slot(slot_ctx, 5, false);
        assert_eq!(found.await, here);
        assert!(director.get(5, None).is_err());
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

        assert_eq!(recall(1), Lookup::Slot(SlotId::new(0)));
        assert_eq!(recall(2), Lookup::Miss);
        assert_eq!(open(2).await.await, Some(SlotId::new(1)));
        assert_eq!(recall(2), Lookup::Slot(SlotId::new(1)));
        assert!(slot_ctx.local().director().get(2, None).is_err());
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

/// The answer of the ctl slot to a question about `shard`, which the data slot learns nothing of.
async fn ask(slot_ctx: &SlotContext<TestData>, shard: i64, may_assign: bool) -> Option<SlotId> {
    let (reply, found) = oneshot::channel();
    let find = ToCtl::FindOrAssign(FindOrAssign {
        shard,
        may_assign,
        reply,
    });
    let ctl = slot_ctx.bridge().mailbox(CTL_SLOT);
    ctl.mail(find).await.unwrap();
    found.await.unwrap()
}
