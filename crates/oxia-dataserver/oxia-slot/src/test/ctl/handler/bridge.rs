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
use std::time::Duration;

use buffa::Message;
use oxia_config::InitialShards;
use oxia_proto::io::oxia::proto::v1::{KeySorting, ShardAssignments};
use oxia_proto::replication::KeySortingType;
use oxia_shard::{Leadership, Role, ShardControl, ShardDirector};
use tokio::sync::oneshot;

use super::*;
use crate::SlotStatus;
use crate::ctl::ctl::tests::{Env, nowhere, on_slot};
use crate::error::SlotError;
use crate::tests::fixtures::{INSTANCE, Start, TestData, on_data_slots, stop};

/// A new shard goes to the slot with the least load, for a call of the server's own instance, and
/// stays there: any call finds it.
#[compio::test]
async fn test_ctl_find_or_assign_shard() {
    let Env { ctl, .. } = Env::new(Start::Bound).await;
    for (shard, slot) in [(1, 0), (2, 1), (3, 0), (1, 0)] {
        assert_eq!(ctl.find_or_assign_shard(4, None), nowhere());
        assert_eq!(
            ctl.find_or_assign_shard(shard, Some(INSTANCE)),
            on_slot(slot)
        );
    }
    for instance_id in [None, Some("cluster-b")] {
        assert_eq!(ctl.find_or_assign_shard(4, instance_id), nowhere());
        assert_eq!(ctl.find_or_assign_shard(2, instance_id), on_slot(1));
    }
    assert_eq!(ctl.find_or_assign_shard(2, None), on_slot(1));
    assert_eq!(ctl.find_or_assign_shard(4, None), nowhere());
}

/// A shard leaves its slot once it is removed, which then has fewer than the others.
#[compio::test]
async fn test_ctl_remove_shard() {
    let Env { ctl, .. } = Env::new(Start::Bound).await;
    for (shard, slot) in [(1, 0), (2, 1), (3, 0)] {
        assert_eq!(
            ctl.find_or_assign_shard(shard, Some(INSTANCE)),
            on_slot(slot)
        );
    }
    ctl.routes.borrow_mut().remove(2);
    assert_eq!(ctl.find_or_assign_shard(2, None), nowhere());
    for shard in [4, 5] {
        assert_eq!(ctl.find_or_assign_shard(shard, Some(INSTANCE)), on_slot(1));
    }
}

/// Opens `shard`, as a call of the server's instance does.
async fn open(slot_ctx: &SlotContext<TestData>, shard: i64) -> Option<u32> {
    let slot = TestData::find_or_assign_slot(slot_ctx, shard, Some(INSTANCE.to_owned())).await;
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
                let made = slot_ctx.local().director().get(shard, None).is_ok();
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

/// Only a call that opens the shard, of the server's instance, places it.
#[compio::test]
async fn test_ctl_slot_find_creates_nothing_for_other_calls() {
    on_data_slots(
        Start::Bound,
        async |slot_ctx, steps| {
            let find = |instance_id: Option<&str>| {
                TestData::find_or_assign_slot(slot_ctx, 1, instance_id.map(str::to_owned))
            };
            // The question for no shard, which only fetches the instance
            let instance_id = TestData::fetch_instance_id(slot_ctx).await;
            assert_eq!(instance_id, Some(INSTANCE));
            assert_eq!(find(None).await, None);
            assert_eq!(find(Some("cluster-b")).await, None);
            assert!(slot_ctx.local().director().get(1, None).is_err());
            steps.wait().await;
            // The first shard of the table; any call finds it from then on
            assert_eq!(open(slot_ctx, 1).await, Some(0));
            assert_eq!(find(None).await, Some(SlotId::new(0)));
        },
        stop,
    )
    .await;
}

/// A shard that left its slot goes to another one, and both slots forget the
/// first.
#[compio::test]
async fn test_ctl_slot_left_places_the_shard_again() {
    on_data_slots(
        Start::Bound,
        async |slot_ctx, steps| {
            let director = slot_ctx.local().director();
            let is_first = slot_ctx.id() == SlotId::new(0);
            for (shard, owner) in [(1, 0), (2, 1), (3, 0)] {
                steps.wait().await;
                assert_eq!(open(slot_ctx, shard).await, Some(owner));
            }
            steps.wait().await;
            if is_first {
                let deleted = director.get(1, None).unwrap();
                deleted.delete("default", -1).await.unwrap();
                TestData::release_shard(slot_ctx, 1).await;
                // The first slot has the most shards once it gets this one
                assert_eq!(open(slot_ctx, 4).await, Some(0));
                assert_eq!(open(slot_ctx, 1).await, Some(1));
                assert!(director.get(1, None).is_err());
                // An answer that waited while a shard left isn't kept
                while TestData::recall_slot(slot_ctx, 1).is_none() {
                    oxia_rt::sleep(Duration::from_millis(1)).await;
                    assert_eq!(open(slot_ctx, 1).await, Some(1));
                }
                assert_eq!(TestData::recall_slot(slot_ctx, 1), Some(SlotId::new(1)));
                steps.wait().await;
            } else {
                assert_eq!(TestData::recall_slot(slot_ctx, 1), Some(SlotId::new(0)));
                steps.wait().await;
                // It was mailed before the shard had a slot again
                while TestData::recall_slot(slot_ctx, 1).is_some() {
                    oxia_rt::sleep(Duration::from_millis(1)).await;
                }
                assert_eq!(open(slot_ctx, 1).await, Some(1));
                assert!(director.get(1, None).is_ok());
                // It has the shard itself now
                assert_eq!(TestData::recall_slot(slot_ctx, 1), Some(SlotId::new(1)));
            }

            // The first slot hears of a shard that left the other one, too
            steps.wait().await;
            if is_first {
                assert_eq!(TestData::recall_slot(slot_ctx, 2), Some(SlotId::new(1)));
                steps.wait().await;
                while TestData::recall_slot(slot_ctx, 2).is_some() {
                    oxia_rt::sleep(Duration::from_millis(1)).await;
                }
            } else {
                steps.wait().await;
                let deleted = director.get(2, None).unwrap();
                deleted.delete("default", -1).await.unwrap();
                TestData::release_shard(slot_ctx, 2).await;
            }
        },
        stop,
    )
    .await;
}

/// A slot whose shards lead has more load than another one with as many, until they stop: the next
/// shard goes to the other one.
#[compio::test]
async fn test_ctl_slot_assigns_a_shard_away_from_the_leaders() {
    on_data_slots(
        Start::Bound,
        async |slot_ctx, _| {
            if slot_ctx.id() != SlotId::new(0) {
                return;
            }
            assert_eq!(open(slot_ctx, 1).await, Some(0));
            assert_eq!(open(slot_ctx, 2).await, Some(1));
            let led = slot_ctx.local().director().get(1, None).unwrap();
            led.new_term("default", Some(1), None).await.unwrap();
            let leadership = Leadership {
                term: 1,
                replication_factor: 1,
                ..Leadership::default()
            };
            led.become_leader("default", leadership).await.unwrap();
            assert_eq!(open(slot_ctx, 3).await, Some(1));
            // As much load, and fewer shards
            assert_eq!(open(slot_ctx, 4).await, Some(0));
            assert_eq!(open(slot_ctx, 5).await, Some(1));
            // Three shards and no leader there, two shards and no leader here
            led.new_term("default", Some(2), None).await.unwrap();
            assert_eq!(open(slot_ctx, 6).await, Some(0));
            assert_eq!(open(slot_ctx, 7).await, Some(0));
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
                    instance_id: Some(INSTANCE.to_owned()),
                    reply,
                })
            };
            let (gone, _) = oneshot::channel();
            ctl.mail(find(gone)).await.unwrap();
            ctl.mail(ToCtl::Left(Left { shard: 1 })).await.unwrap();
            let (reply, found) = oneshot::channel();
            ctl.mail(find(reply)).await.unwrap();
            let expected = Found::Slot {
                slot: SlotId::new(0),
                instance_id: Some(INSTANCE.to_owned()),
            };
            assert_eq!(found.await.unwrap(), expected);
            stop(ctl_slot).await;
        },
    )
    .await;
}

fn shards(count: u32) -> InitialShards {
    InitialShards {
        count,
        key_sorting: KeySortingType::NATURAL,
        notifications_enabled: true,
    }
}

async fn lead(slot_ctx: &SlotContext<TestData>, count: u32) -> Result<(), SlotError> {
    let shards = shards(count);
    let (reply, led) = oneshot::channel();
    let ctl = slot_ctx.bridge().mailbox(SlotId::new(0));
    ctl.mail(ToCtl::Lead(Lead { shards, reply })).await.unwrap();
    led.await.unwrap()
}

/// The data slots lead the shards, and then have their assignments, which name
/// as the leader the authority that each client connected to.
#[compio::test]
async fn test_ctl_slot_lead_initial_shards() {
    on_data_slots(
        Start::InitialShards,
        async |slot_ctx, steps| {
            let state = slot_ctx.local();
            let id = slot_ctx.id().index() as i64;
            if id == 0 {
                lead(slot_ctx, 3).await.unwrap();
            }
            while !state.assignments().initialized() {
                state.assignments().changed().await;
            }
            for shard in 0..3 {
                let led = state.director().get(shard, Some(Role::Leader));
                assert_eq!(led.is_ok(), shard % 2 == id);
                let slot = TestData::find_or_assign_slot(slot_ctx, shard, None).await;
                assert_eq!(slot, Some(SlotId::new(shard as u32 % 2)));
            }
            assert_eq!(state.status(), SlotStatus::Serving);
            assert_eq!(TestData::fetch_instance_id(slot_ctx).await, None);
            assert_eq!(TestData::find_or_assign_slot(slot_ctx, 3, None).await, None);

            let updates = state.assignments();
            let updates = updates.register_for_updates(b"", || Ok(b"localhost:6648".to_vec()));
            let assignments = updates.unwrap().next().await.unwrap();
            let assignments = ShardAssignments::decode_from_slice(&assignments).unwrap();
            let namespace = &assignments.namespaces["default"];
            assert_eq!(namespace.key_sorting, KeySorting::KEY_SORTING_NATURAL);
            let leaders = namespace.assignments.iter();
            let leaders: Vec<_> = leaders.map(|s| (s.shard, s.leader.as_slice())).collect();
            let leader = b"localhost:6648".as_slice();
            assert_eq!(leaders, [(0, leader), (1, leader), (2, leader)]);

            // A shard at the last term can't lead again
            steps.wait().await;
            if id == 1 {
                let shard = state.director().get(1, None).unwrap();
                shard
                    .new_term("default", Some(i64::MAX), None)
                    .await
                    .unwrap();
                let error = lead(slot_ctx, 3).await.unwrap_err();
                assert!(error.to_string().starts_with("failed to lead shard 1: "));
            }
        },
        stop,
    )
    .await;
}

/// No shards are one, as in Go.
#[compio::test]
async fn test_ctl_slot_leads_one_initial_shard_at_least() {
    on_data_slots(
        Start::InitialShards,
        async |slot_ctx, _| {
            if slot_ctx.id() == SlotId::new(0) {
                lead(slot_ctx, 0).await.unwrap();
                let director = slot_ctx.local().director();
                assert!(director.get(0, Some(Role::Leader)).is_ok());
                assert!(director.get(1, None).is_err());
            }
        },
        async |ctl| {
            // The data slots have stopped
            let (reply, led) = oneshot::channel();
            let shards = shards(2);
            let message = ToCtl::Lead(Lead { shards, reply });
            ctl.mailbox().mail(message).await.unwrap();
            let error = led.await.unwrap().unwrap_err();
            assert!(matches!(error, SlotError::SlotStopped), "{error}");
            stop(ctl).await;
        },
    )
    .await;
}
