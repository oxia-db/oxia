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

//! The tests of the ctl slot, on real slots of grpc-compio, joined to two real data slots, then those
//! of its changes, without a thread.

use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use buffa::Message;
use grpc_compio::routing::SlotId;
use grpc_compio::server::Slot;
use oxia_async::{Watch, watch};
use oxia_config::InitialShards;
use oxia_db::tests::{Logs, poll_now};
use oxia_proto::DEFAULT_NAMESPACE;
use oxia_proto::io::oxia::proto::v1::{
    KeySorting, NamespaceShardsAssignment, ShardAssignment, ShardAssignments,
};
use oxia_proto::replication::KeySortingType;
use oxia_shard::tests::TempDir;
use oxia_shard::{Leadership, Role, ShardControl, ShardDirector};
use tokio::sync::oneshot;

use super::*;
use crate::SlotStatus;
use crate::ctl::initial_shards::generate_assignments;
use crate::error::SlotError;
use crate::tests::fixtures::{
    INSTANCE, Start, TestCtl, TestData, leading, new_ctl_slot, no_routes, on_data_slots, stop,
};

/// Opens `shard`, as a call of the server's instance does.
async fn open(slot_ctx: &SlotContext<TestData>, shard: i64) -> Option<u32> {
    let slot =
        TestData::find_or_assign_slot(slot_ctx, shard, true, Some(INSTANCE.to_owned())).await;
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
            let find = |may_assign, instance_id: Option<&str>| {
                TestData::find_or_assign_slot(
                    slot_ctx,
                    1,
                    may_assign,
                    instance_id.map(str::to_owned),
                )
            };
            // The question for no shard, which only fetches the instance
            let instance_id = TestData::fetch_instance_id(slot_ctx).await;
            assert_eq!(instance_id, Some(INSTANCE));
            assert_eq!(find(false, Some(INSTANCE)).await, None);
            assert_eq!(find(true, None).await, None);
            assert_eq!(find(true, Some("cluster-b")).await, None);
            assert!(slot_ctx.local().director().get(1, None).is_err());
            steps.wait().await;
            // The first shard of the table; any call finds it from then on
            assert_eq!(open(slot_ctx, 1).await, Some(0));
            assert_eq!(find(false, None).await, Some(SlotId::new(0)));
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

/// The ctl slot refuses what a coordinator still changes as the server closes: the data slots keep
/// the assignments that they have.
#[compio::test]
async fn test_ctl_slot_refuses_the_changes_once_the_server_closes() {
    let (assignments, mut latest) = watch();
    let files = TempDir::new("ctl-slot");
    let dir = files.0.clone();
    let ctl = Slot::new("ctl")
        .mailbox(move |_: SlotContext| async move {
            new_ctl_slot(Start::Bound, &dir, Default::default(), assignments).await
        })
        .add_server(|slot_ctx: SlotContext<TestCtl>| async move {
            let slot = slot_ctx.local();
            slot.assign(leading("server1")).unwrap();
            slot.tasks().ctx().cancel();
            let refused = slot.assign(leading("server2")).unwrap_err();
            assert!(matches!(refused, SlotError::ServerClosing), "{refused}");
            let refused = slot.bind(INSTANCE).await.unwrap_err();
            assert!(matches!(refused, SlotError::ServerClosing), "{refused}");
            no_routes()
        })
        .serve();
    ctl.ready().await.unwrap();
    ctl.shutdown();
    ctl.await.unwrap();
    assert_eq!(latest.next().await.leader(1), Some(&b"server1"[..]));
    assert!(poll_now(latest.next()).is_pending());
}

/// The ctl slot goes on once its data slots, and whoever asked, are gone.
#[compio::test]
async fn test_ctl_slot_without_its_data_slots() {
    on_data_slots(
        Start::Bound,
        async |_, _| {},
        async |ctl_slot| {
            let ctl = ctl_slot.mailbox();
            let find = |reply| ToCtl::FindOrAssign {
                shard: 1,
                may_assign: true,
                instance_id: Some(INSTANCE.to_owned()),
                reply,
            };
            let (gone, _) = oneshot::channel();
            ctl.mail(find(gone)).await.unwrap();
            ctl.mail(ToCtl::Left { shard: 1 }).await.unwrap();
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
    ctl.mail(ToCtl::Lead { shards, reply }).await.unwrap();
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
                let slot = TestData::find_or_assign_slot(slot_ctx, shard, false, None).await;
                assert_eq!(slot, Some(SlotId::new(shard as u32 % 2)));
            }
            assert_eq!(state.status(), SlotStatus::Serving);
            assert_eq!(TestData::fetch_instance_id(slot_ctx).await, None);
            assert_eq!(
                TestData::find_or_assign_slot(slot_ctx, 3, false, None).await,
                None
            );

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
            let message = ToCtl::Lead { shards, reply };
            ctl.mailbox().mail(message).await.unwrap();
            let error = led.await.unwrap().unwrap_err();
            assert!(matches!(error, SlotError::SlotStopped), "{error}");
            stop(ctl).await;
        },
    )
    .await;
}

/// The ctl slot of two data slots, without its thread, and the assignments that they watch.
struct Env {
    ctl: TestCtl,
    latest: Watch<Arc<Assignments>>,
    _files: TempDir,
}

impl Env {
    async fn new(start: Start) -> Self {
        let (assignments, latest) = watch();
        let files = TempDir::new("ctl");
        let ctl = new_ctl_slot(start, &files.0, Default::default(), assignments).await;
        Env {
            ctl: ctl.unwrap(),
            latest,
            _files: files,
        }
    }

    /// The assignments that the data slots got since the last call, if any.
    fn given(&mut self) -> Option<Arc<Assignments>> {
        match poll_now(self.latest.next()) {
            Poll::Ready(assignments) => Some(assignments),
            Poll::Pending => None,
        }
    }
}

/// What a server of [`INSTANCE`] answers for a shard on `slot`.
fn on_slot(slot: u32) -> Found {
    Found::Slot {
        slot: SlotId::new(slot),
        instance_id: Some(INSTANCE.to_owned()),
    }
}

/// What a server of [`INSTANCE`] answers for a shard on no slot.
fn nowhere() -> Found {
    Found::None {
        instance_id: Some(INSTANCE.to_owned()),
    }
}

/// The assignments in which `leader` leads the shard 1, and which allow one authority.
fn assignments(leader: &str) -> ShardAssignments {
    let shard = ShardAssignment {
        shard: 1,
        leader: leader.into(),
        ..ShardAssignment::default()
    };
    let namespace = NamespaceShardsAssignment {
        assignments: vec![shard],
        ..NamespaceShardsAssignment::default()
    };
    ShardAssignments {
        namespaces: [("default".to_owned(), namespace)].into_iter().collect(),
        allowed_authorities: vec![b"oxia:6648".to_vec()],
        ..ShardAssignments::default()
    }
}

/// A new shard goes to the slot with the least load, for a call of the server's own instance, and
/// stays there: any call finds it.
#[compio::test]
async fn test_ctl_find_or_assign_shard() {
    let Env { ctl, .. } = Env::new(Start::Bound).await;
    for (shard, slot) in [(1, 0), (2, 1), (3, 0), (1, 0)] {
        assert_eq!(ctl.find_shard(4), nowhere());
        assert_eq!(
            ctl.find_or_assign_shard(shard, Some(INSTANCE)),
            on_slot(slot)
        );
    }
    for instance_id in [None, Some("cluster-b")] {
        assert_eq!(ctl.find_or_assign_shard(4, instance_id), nowhere());
        assert_eq!(ctl.find_or_assign_shard(2, instance_id), on_slot(1));
    }
    assert_eq!(ctl.find_shard(2), on_slot(1));
    assert_eq!(ctl.find_shard(4), nowhere());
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
    assert_eq!(ctl.find_shard(2), nowhere());
    for shard in [4, 5] {
        assert_eq!(ctl.find_or_assign_shard(shard, Some(INSTANCE)), on_slot(1));
    }
}

/// A handshake binds the server once. Nothing is placed before, not even for a call that names no
/// instance: a data slot must not take the server for a standalone one.
#[compio::test]
async fn test_ctl_bind() {
    let Env { ctl, .. } = Env::new(Start::Unbound).await;
    assert_eq!(
        ctl.find_or_assign_shard(1, Some(INSTANCE)),
        Found::NotInitialized
    );
    assert_eq!(ctl.find_or_assign_shard(1, None), Found::NotInitialized);
    assert_eq!(ctl.find_shard(1), Found::NotInitialized);
    assert_eq!(ctl.bind(INSTANCE).await.unwrap(), Binding::Bound);
    assert_eq!(ctl.find_shard(1), nowhere());
    assert_eq!(ctl.bind(INSTANCE).await.unwrap(), Binding::AlreadyBound);
    let refused = ctl.bind("cluster-b").await.unwrap_err();
    assert!(matches!(refused, SlotError::InstanceIdMismatch { .. }));
    assert_eq!(ctl.find_or_assign_shard(1, Some(INSTANCE)), on_slot(0));
}

/// The data slots get each version whole, with what the calls look up in it.
#[compio::test]
async fn test_ctl_assign() {
    let mut env = Env::new(Start::Unbound).await;
    assert!(env.given().is_none());
    for leader in ["server1", "server2"] {
        env.ctl.assign(assignments(leader)).unwrap();
        let given = env.given().unwrap();
        assert_eq!(given.leader(1), Some(leader.as_bytes()));
        assert!(given.allows("oxia:6648"));
        assert!(!given.allows("other:6648"));
        assert!(!given.is_standalone());
    }
}

/// A standalone server has no instance: its own calls, which name none, place the shards. Its
/// assignments allow any authority.
#[compio::test]
async fn test_ctl_of_a_standalone_server() {
    let mut env = Env::new(Start::InitialShards).await;
    assert_eq!(env.ctl.find_shard(0), Found::None { instance_id: None });
    let found = Found::Slot {
        slot: SlotId::new(0),
        instance_id: None,
    };
    assert_eq!(env.ctl.find_or_assign_shard(0, None), found);
    assert_eq!(env.ctl.find_shard(0), found);

    let assignments = generate_assignments(1, KeySortingType::NATURAL);
    env.ctl.assign(assignments).unwrap();
    let given = env.given().unwrap();
    assert!(given.is_standalone());
    assert!(given.allows("any:6648"));
}

/// A server that closes says where the shards are, and changes nothing.
#[compio::test]
async fn test_ctl_close() {
    let mut env = Env::new(Start::Bound).await;
    env.ctl.assign(assignments("server1")).unwrap();
    assert_eq!(env.given().unwrap().leader(1), Some(&b"server1"[..]));
    assert_eq!(env.ctl.find_or_assign_shard(1, Some(INSTANCE)), on_slot(0));
    env.ctl.tasks().ctx().cancel();
    assert_eq!(env.ctl.find_shard(1), on_slot(0));
    let refused = env.ctl.assign(assignments("server2")).unwrap_err();
    assert!(matches!(refused, SlotError::ServerClosing), "{refused}");
    assert!(env.given().is_none());
    let refused = env.ctl.bind(INSTANCE).await.unwrap_err();
    assert!(matches!(refused, SlotError::ServerClosing), "{refused}");
    let debug = format!("{:?}", env.ctl);
    assert!(
        debug.starts_with("CtlSlot { closing: true, routes: "),
        "{debug}"
    );
    // The health checks hear of it from its task
    env.ctl.assignments().changed().await;
    assert!(env.ctl.assignments().is_closed());

    // A data slot must not take this server for a standalone one
    let env = Env::new(Start::Unbound).await;
    env.ctl.tasks().ctx().cancel();
    assert_eq!(env.ctl.find_or_assign_shard(1, None), Found::NotInitialized);
}

/// As Go, which logs the assignments only at the debug level, and never those of a standalone
/// server.
#[compio::test]
async fn test_ctl_assign_logs() {
    let env = Env::new(Start::Bound).await;
    let standalone = Env::new(Start::InitialShards).await;
    // With a second subscriber, each log asks the subscriber of its thread
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    for (level, expected) in [
        (tracing::Level::INFO, " INFO Update shard assignments.\n"),
        (
            tracing::Level::DEBUG,
            "DEBUG Update shard assignments. assignments=Assignments { leaders: \
                 {\"default\": {1: \"server1\"}}, allowed_authorities: {\"oxia:6648\"}, .. }\n",
        ),
    ] {
        let logs = Logs::default();
        let writer = logs.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(level)
            .with_target(false)
            .without_time()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        let _logged = tracing::subscriber::set_default(subscriber);
        standalone.ctl.assign(assignments("server1")).unwrap();
        assert_eq!(logs.text(), "");
        env.ctl.assign(assignments("server1")).unwrap();
        assert_eq!(logs.text(), expected);
    }
}

/// The log of a new version shows the leaders of the shards, and the
/// authorities, in order and as text.
#[test]
fn test_logged_debug() {
    let shard = |shard, leader: &str| ShardAssignment {
        shard,
        leader: leader.into(),
        ..ShardAssignment::default()
    };
    let namespace = |assignments| NamespaceShardsAssignment {
        assignments,
        ..NamespaceShardsAssignment::default()
    };
    let namespaces = [
        (
            "ns".to_owned(),
            namespace(vec![shard(3, "s3:1"), shard(2, "")]),
        ),
        (DEFAULT_NAMESPACE.to_owned(), namespace(vec![])),
    ];
    let message = ShardAssignments {
        namespaces: namespaces.into_iter().collect(),
        allowed_authorities: vec![b"b:1".to_vec(), b"a\xff:1".to_vec()],
        ..ShardAssignments::default()
    };
    assert_eq!(
        format!("{:?}", Logged(&message)),
        r#"Assignments { leaders: {"default": {}, "ns": {2: "", 3: "s3:1"}}, allowed_authorities: {"a\\xff:1", "b:1"}, .. }"#
    );
}
