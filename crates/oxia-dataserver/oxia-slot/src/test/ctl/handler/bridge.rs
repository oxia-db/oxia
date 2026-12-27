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

//! The messages of the ctl slot, on real slots of grpc-compio, joined to two real data slots, and what
//! it answers of a shard, without a thread.

use std::sync::{Arc, Mutex};

use buffa::Message;
use oxia_config::InitialShards;
use oxia_proto::io::oxia::proto::v1::{KeySorting, ShardAssignments};
use oxia_proto::replication::KeySortingType;
use tokio::sync::oneshot;

use grpc_compio::routing::SlotId;
use grpc_compio::server::SlotContext;

use super::*;
use crate::admission::ServerInstance;
use crate::error::SlotError;
use crate::tests::fixtures::{Start, TestData, find_slot, on_data_slots, stop};

/// Has `shard` assigned, and makes it if its slot is this one, as a call of the server's instance does.
async fn open(slot_ctx: &SlotContext<TestData>, shard: i64) -> Option<u32> {
    let slot = find_slot(slot_ctx, shard, true).await;
    if slot == Some(slot_ctx.id()) {
        let director = &slot_ctx.local().director;
        director.get_or_create(shard, "default").unwrap();
    }
    slot.map(|slot| slot.index() as u32)
}

/// Two data slots that ask for the same new shard at once get the same slot,
/// which alone makes it.
#[compio::test]
async fn test_ctl_slot_find_places_a_new_shard_once() {
    let found = Arc::new(Mutex::new(Vec::new()));
    let answers = Arc::clone(&found);
    on_data_slots(
        Start::Bound,
        async move |slot_ctx, steps| {
            for shard in 0..20 {
                steps.wait().await;
                let owner = open(slot_ctx, shard).await;
                answers.lock().unwrap().push((shard, owner));
                let is_here = owner == Some(slot_ctx.id().index() as u32);
                let made = slot_ctx.local().director.get(shard, None).is_ok();
                assert_eq!(made, is_here);
            }
        },
        stop,
    )
    .await;
    let mut found = Arc::into_inner(found).unwrap().into_inner().unwrap();
    found.sort_unstable();
    let expected = (0..20).flat_map(|shard| [(shard, Some(shard as u32 % 2)); 2]);
    assert_eq!(found, expected.collect::<Vec<_>>());
}

/// Only a call that may assign the shard places it.
#[compio::test]
async fn test_ctl_slot_find_creates_nothing_for_other_calls() {
    on_data_slots(
        Start::Bound,
        async |slot_ctx, steps| {
            let find = || find_slot(slot_ctx, 1, false);
            assert_eq!(find().await, None);
            assert!(slot_ctx.local().director.get(1, None).is_err());
            steps.wait().await;
            // The first shard of the table; any call finds it from then on
            assert_eq!(open(slot_ctx, 1).await, Some(0));
            assert_eq!(find().await, Some(SlotId::new(0)));
        },
        stop,
    )
    .await;
}

/// The ctl slot goes on once its data slots, and whoever asked, are gone.
#[compio::test]
async fn test_ctl_slot_without_its_data_slots() {
    on_data_slots(
        Start::Bound,
        async |_, _| {},
        async |ctl_slot| {
            let ctl = ctl_slot.mailbox();
            let find = |reply| {
                ToCtl::FindOrAssign(FindOrAssign {
                    shard: 1,
                    may_assign: true,
                    reply,
                })
            };
            let (gone, _) = oneshot::channel();
            ctl.mail(find(gone)).await.unwrap();
            ctl.mail(ToCtl::Left(Left { shard: 1 })).await.unwrap();
            let (reply, found) = oneshot::channel();
            ctl.mail(find(reply)).await.unwrap();
            assert_eq!(found.await.unwrap(), Some(SlotId::new(0)));
            stop(ctl_slot).await;
        },
    )
    .await;
}
