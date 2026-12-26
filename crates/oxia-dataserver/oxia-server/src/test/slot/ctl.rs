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

//! The tests of the ctl slot, on real slots of grpc-compio, joined to two real
//! data slots.

use std::net::{Ipv4Addr, SocketAddr};
use std::path::Path;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use grpc_compio::BoxError;
use grpc_compio::routing::SlotId;
use grpc_compio::server::{Routes, Server, Slot, SlotBridge, SlotHandle, Slots};
use oxia_async::{Publisher, watch};
use oxia_ctl::error::CtlError;
use oxia_ctl::{Assignments, Binding, Found};
use oxia_db::tests::poll_now;
use oxia_proto::io::oxia::proto::v1::{KeySorting, ShardAssignments};
use oxia_proto::replication::KeySortingType;
use oxia_rt::Runtime;
use oxia_shard::ShardDirector;
use oxia_shard::rpc::ReplicationRpcProvider;
use oxia_shard::tests::Env;
use roble::sim::SimFs;
use tokio::sync::{Barrier, oneshot};

use super::*;
use crate::error::DataServerError;
use crate::server::StandaloneShards;
use crate::service::tests::fixtures::leading;
use crate::slot::SlotStatus;

const INSTANCE: &str = "cluster-a";

type Ctl = CtlSlot<SimFs, ReplicationRpcProvider>;

type TestData = Data<SimFs, ReplicationRpcProvider>;

/// What a ctl slot starts with.
#[derive(Debug, Clone, Copy)]
enum Start {
    /// A standalone server.
    Standalone,
    /// No handshake has bound the server yet.
    Unbound,
    /// The `MANIFEST` has [`INSTANCE`].
    Bound,
}

/// The ctl slot of two data slots, which watch the `assignments`.
async fn new_ctl(start: Start, assignments: Publisher<Arc<Assignments>>) -> Result<Ctl, BoxError> {
    if matches!(start, Start::Standalone) {
        return Ok(Ctl::new(2, None, assignments));
    }
    let manifest = Manifest::open(SimFs::new(), Path::new("db")).await?;
    if matches!(start, Start::Bound) {
        manifest.set_instance_id(INSTANCE).await?;
    }
    Ok(Ctl::new(2, Some(manifest), assignments))
}

/// A server that a slot needs to run a check before it is ready.
fn no_routes() -> Result<grpc_compio::server::Router, BoxError> {
    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let mut server = Server::builder().listen(address);
    Ok(server.add_routes(Routes::default()))
}

/// Runs `check` on two data slots at once, with a barrier for their steps, and
/// then `after`, once they have stopped, with the ctl slot.
fn on_data_slots(
    start: Start,
    check: impl AsyncFn(&SlotContext<TestData>, &Barrier) + Send + Sync + 'static,
    after: impl AsyncFnOnce(&SlotHandle<Ctl>),
) {
    let check = Arc::new(check);
    let steps = Arc::new(Barrier::new(2));
    Runtime::block_on_compio(|_| async {
        let mail = SlotBridge::<Ctl, TestData>::new();
        let (assignments, latest) = watch();
        let data = Slots::new("data", 2)
            .mailbox(move |_: SlotContext| {
                let runtime = Runtime::compio();
                let director = Env::new(runtime.clone()).director;
                TestData::new(runtime, director, latest.clone(), Rc::default())
            })
            .bridge(&mail)
            .add_server(move |slot_ctx: SlotContext<TestData>| {
                let (check, steps) = (Arc::clone(&check), Arc::clone(&steps));
                async move {
                    check(&slot_ctx, &steps).await;
                    no_routes()
                }
            })
            .serve();
        let ctl = Slot::new("ctl")
            .mailbox(move |_: SlotContext| new_ctl(start, assignments))
            .bridge(&mail)
            .serve();
        data.ready().await.unwrap();
        data.shutdown();
        data.await.unwrap();
        after(&ctl).await;
        ctl.shutdown();
        ctl.await.unwrap();
    })
    .unwrap();
}

/// The answer of the ctl slot, which runs, to a message that a data slot sends.
async fn ask<T>(
    slot_ctx: &SlotContext<TestData>,
    message: impl FnOnce(oneshot::Sender<T>) -> ToCtl,
) -> T {
    TestData::ask_ctl(slot_ctx, message).await.unwrap()
}

/// Opens `shard`, as a call of the server's instance does.
async fn open(slot_ctx: &SlotContext<TestData>, shard: i64) -> Option<u32> {
    let slot = TestData::find_slot(slot_ctx, shard, true, Some(INSTANCE.to_owned())).await;
    slot.map(|slot| slot.index() as u32)
}

/// The assignments in which `leader` leads the shard 1, and which allow one authority.
fn assignments(leader: &str) -> Box<ShardAssignments> {
    Box::new(ShardAssignments {
        allowed_authorities: vec![b"oxia:6648".to_vec()],
        ..leading(leader)
    })
}

/// Pushes the [`assignments`] of `leader`, and returns once the ctl slot has them.
async fn assign(slot_ctx: &SlotContext<TestData>, leader: &str) {
    let assignments = assignments(leader);
    let assigned = ask(slot_ctx, |reply| ToCtl::Assign { assignments, reply });
    assigned.await.unwrap();
}

/// Two data slots that ask for the same new shard at once get the same slot,
/// which alone makes it.
#[test]
fn test_ctl_slot_find_places_a_new_shard_once() {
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
                let made = slot_ctx.local().director().get(shard).is_ok();
                assert_eq!(made, is_here);
            }
        },
        async |_| {},
    );
    let mut found = Arc::into_inner(found).unwrap().into_inner().unwrap();
    found.sort_unstable();
    let expected = (0..20).flat_map(|shard| [(shard, Some(shard as u32 % 2)); 2]);
    assert_eq!(found, expected.collect::<Vec<_>>());
}

/// Only a call that opens the shard, of the server's instance, places it.
#[test]
fn test_ctl_slot_find_creates_nothing_for_other_calls() {
    on_data_slots(
        Start::Bound,
        async |slot_ctx, steps| {
            let find = |may_open, instance_id: Option<&str>| {
                TestData::find_slot(slot_ctx, 1, may_open, instance_id.map(str::to_owned))
            };
            // The question for no shard, which only fetches the instance
            let instance_id = TestData::fetch_instance_id(slot_ctx).await;
            assert_eq!(instance_id, Some(INSTANCE));
            assert_eq!(find(false, Some(INSTANCE)).await, None);
            assert_eq!(find(true, None).await, None);
            assert_eq!(find(true, Some("cluster-b")).await, None);
            assert!(slot_ctx.local().director().get(1).is_err());
            steps.wait().await;
            // The first shard of the table; any call finds it from then on
            assert_eq!(open(slot_ctx, 1).await, Some(0));
            assert_eq!(find(false, None).await, Some(SlotId::new(0)));
        },
        async |_| {},
    );
}

/// A shard that left its slot goes to another one, and both slots forget the
/// first.
#[test]
fn test_ctl_slot_left_places_the_shard_again() {
    on_data_slots(
        Start::Bound,
        async |slot_ctx, steps| {
            let state = slot_ctx.local();
            let director = state.director();
            let is_first = slot_ctx.id() == SlotId::new(0);
            for (shard, owner) in [(1, 0), (2, 1), (3, 0)] {
                steps.wait().await;
                assert_eq!(open(slot_ctx, shard).await, Some(owner));
            }
            steps.wait().await;
            if is_first {
                let deleted = director.get(1).unwrap();
                deleted.delete("default", -1).await.unwrap();
                TestData::release_shard(slot_ctx, 1).await;
                // The first slot has the most shards once it gets this one
                assert_eq!(open(slot_ctx, 4).await, Some(0));
                assert_eq!(open(slot_ctx, 1).await, Some(1));
                assert!(director.get(1).is_err());
                // An answer that waited while a shard left isn't kept
                while state.recall_slot(1).is_none() {
                    oxia_rt::sleep(Duration::from_millis(1)).await;
                    assert_eq!(open(slot_ctx, 1).await, Some(1));
                }
                assert_eq!(state.recall_slot(1), Some(SlotId::new(1)));
                steps.wait().await;
            } else {
                assert_eq!(state.recall_slot(1), Some(SlotId::new(0)));
                steps.wait().await;
                // It was mailed before the shard had a slot again
                while state.recall_slot(1).is_some() {
                    oxia_rt::sleep(Duration::from_millis(1)).await;
                }
                assert_eq!(open(slot_ctx, 1).await, Some(1));
                assert!(director.get(1).is_ok());
                assert_eq!(state.recall_slot(1), None);
            }
        },
        async |_| {},
    );
}

/// Before a handshake, nothing is placed. The first instance stays.
#[test]
fn test_ctl_slot_bind() {
    on_data_slots(
        Start::Unbound,
        async |slot_ctx, steps| {
            let bind = |instance_id: &'static str| {
                ask(slot_ctx, move |reply| ToCtl::Bind {
                    instance_id: instance_id.to_owned(),
                    reply,
                })
            };
            let state = slot_ctx.local();
            assert_eq!(open(slot_ctx, 1).await, None);
            assert_eq!(state.status(), SlotStatus::Pending);
            steps.wait().await;
            if slot_ctx.id() == SlotId::new(0) {
                let refused = bind("").await.unwrap_err();
                assert!(matches!(refused, CtlError::EmptyInstanceId));
                assert_eq!(open(slot_ctx, 1).await, None);
                assert_eq!(bind(INSTANCE).await.unwrap(), Binding::Bound);
                assert_eq!(bind(INSTANCE).await.unwrap(), Binding::AlreadyBound);
                let refused = bind("cluster-b").await.unwrap_err();
                assert!(matches!(refused, CtlError::OtherInstanceId { .. }));
            }
            steps.wait().await;
            assert_eq!(open(slot_ctx, 1).await, Some(0));
            assert_eq!(state.status(), SlotStatus::Serving);
            assert_eq!(state.instance_id(), Some(INSTANCE));
        },
        async |_| {},
    );
}

/// Each data slot gets the assignments, whichever one a coordinator pushed them to, and then
/// each new version of them, for its clients too.
#[test]
fn test_ctl_slot_assign() {
    on_data_slots(
        Start::Unbound,
        async |slot_ctx, steps| {
            let is_pushed_to = slot_ctx.id() == SlotId::new(1);
            if is_pushed_to {
                assign(slot_ctx, "server1").await;
            }
            let latest = slot_ctx.local().assignments();
            while !latest.initialized() {
                latest.changed().await;
            }
            assert!(latest.has_authority("oxia:6648"));
            assert!(!latest.has_authority("other:6648"));
            let mut client = latest.register_for_updates(b"", None).unwrap();
            assert_eq!(client.next().await, Some(leading("server1")));
            // Both slots have a client that waits
            steps.wait().await;
            if is_pushed_to {
                assign(slot_ctx, "server2").await;
            }
            assert_eq!(client.next().await, Some(leading("server2")));
            assert_eq!(latest.leader(1), Some(b"server2".to_vec()));
        },
        async |_| {},
    );
}

/// The ctl slot refuses what a coordinator still pushes as the server closes: the data slots keep
/// the assignments that they have.
#[test]
fn test_ctl_slot_refuses_the_changes_once_the_server_closes() {
    Runtime::block_on_compio(|_| async {
        let (assignments, mut latest) = watch();
        let ctl = Slot::new("ctl")
            .mailbox(move |_: SlotContext| new_ctl(Start::Bound, assignments))
            .add_server(|slot_ctx: SlotContext<Ctl>| async move {
                let state = slot_ctx.local();
                let assign = async |leader| {
                    let (reply, assigned) = oneshot::channel();
                    let assignments = self::assignments(leader);
                    let message = ToCtl::Assign { assignments, reply };
                    state.on_message(&slot_ctx, message).await;
                    assigned.await.unwrap()
                };
                assign("server1").await.unwrap();
                state.on_shutdown(&slot_ctx).await;
                let refused = assign("server2").await.unwrap_err();
                assert!(matches!(refused, CtlError::Closing), "{refused}");
                no_routes()
            })
            .serve();
        ctl.ready().await.unwrap();
        ctl.shutdown();
        ctl.await.unwrap();
        assert_eq!(latest.next().await.leader(1), Some(&b"server1"[..]));
        assert!(poll_now(latest.next()).is_pending());
    })
    .unwrap();
}

/// The ctl slot goes on once its data slots, and whoever asked, are gone.
#[test]
fn test_ctl_slot_without_its_data_slots() {
    on_data_slots(
        Start::Bound,
        async |_, _| {},
        async |ctl| {
            let ctl = ctl.mailbox();
            let find = |reply| ToCtl::Find {
                shard: 1,
                may_open: true,
                instance_id: Some(INSTANCE.to_owned()),
                reply,
            };
            let (gone, _) = oneshot::channel();
            ctl.mail(find(gone)).await.unwrap();
            ctl.mail(ToCtl::Left { shard: 1 }).await.unwrap();
            let (reply, assigned) = oneshot::channel();
            let assignments = assignments("server1");
            let assign = ToCtl::Assign { assignments, reply };
            ctl.mail(assign).await.unwrap();
            assigned.await.unwrap().unwrap();
            let (reply, found) = oneshot::channel();
            ctl.mail(find(reply)).await.unwrap();
            let expected = Found::Slot {
                slot: SlotId::new(0),
                instance_id: Some(INSTANCE.to_owned()),
            };
            assert_eq!(found.await.unwrap(), expected);
        },
    );
}

fn shards(count: u32) -> StandaloneShards {
    StandaloneShards {
        count,
        key_sorting: KeySortingType::NATURAL,
        notifications_enabled: true,
    }
}

async fn lead(slot_ctx: &SlotContext<TestData>, count: u32) -> Result<(), DataServerError> {
    let shards = shards(count);
    ask(slot_ctx, |reply| ToCtl::Lead { shards, reply }).await
}

/// The data slots lead the shards, and then have their assignments, which name
/// as the leader the authority that each client connected to.
#[test]
fn test_ctl_slot_lead_standalone() {
    on_data_slots(
        Start::Standalone,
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
                let leads = match state.director().get(shard) {
                    Ok(shard) => shard.reader().await.is_ok(),
                    Err(_) => false,
                };
                assert_eq!(leads, shard % 2 == id);
                let slot = TestData::find_slot(slot_ctx, shard, false, None).await;
                assert_eq!(slot, Some(SlotId::new(shard as u32 % 2)));
            }
            assert_eq!(state.status(), SlotStatus::Serving);
            assert_eq!(TestData::fetch_instance_id(slot_ctx).await, None);
            assert_eq!(TestData::find_slot(slot_ctx, 3, false, None).await, None);

            let updates = state.assignments();
            let updates = updates.register_for_updates(b"", Some("localhost:6648"));
            let assignments = updates.unwrap().next().await.unwrap();
            let namespace = &assignments.namespaces["default"];
            assert_eq!(namespace.key_sorting, KeySorting::KEY_SORTING_NATURAL);
            let leaders = namespace.assignments.iter();
            let leaders: Vec<_> = leaders.map(|s| (s.shard, s.leader.as_slice())).collect();
            let leader = b"localhost:6648".as_slice();
            assert_eq!(leaders, [(0, leader), (1, leader), (2, leader)]);

            // A shard at the last term can't lead again
            steps.wait().await;
            if id == 1 {
                let shard = state.director().get(1).unwrap();
                let fenced = shard.new_term("default", i64::MAX, None);
                fenced.await.unwrap();
                let error = lead(slot_ctx, 3).await.unwrap_err();
                assert!(error.to_string().starts_with("failed to lead shard 1: "));
            }
        },
        async |_| {},
    );
}

/// No shards are one, as in Go.
#[test]
fn test_ctl_slot_lead_standalone_leads_one_shard_at_least() {
    on_data_slots(
        Start::Standalone,
        async |slot_ctx, _| {
            if slot_ctx.id() == SlotId::new(0) {
                lead(slot_ctx, 0).await.unwrap();
                let director = slot_ctx.local().director();
                let led = director.get(0).unwrap();
                assert!(led.reader().await.is_ok());
                assert!(director.get(1).is_err());
            }
        },
        async |ctl| {
            // The data slots have stopped
            let (reply, led) = oneshot::channel();
            let shards = shards(2);
            let message = ToCtl::Lead { shards, reply };
            ctl.mailbox().mail(message).await.unwrap();
            let error = led.await.unwrap().unwrap_err();
            assert!(matches!(error, DataServerError::Stopped), "{error}");
        },
    );
}
