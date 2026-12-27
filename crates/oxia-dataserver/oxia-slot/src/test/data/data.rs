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

//! The tests of a data slot, on real slots of grpc-compio, joined to a real ctl slot. A test
//! holds the ctl slot to choose what happens before a question of the data slot is answered, and
//! leaves the task that asks alone to choose what happens before it reads the answer.

use std::net::{Ipv4Addr, TcpListener};
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;

use buffa::Message;
use grpc_compio::server::SlotHandle;
use oxia_async::watch;
use oxia_config::{Config, InitialShards};
use oxia_db::tests::poll_now;
use oxia_error::Code;
use oxia_proto::replication::KeySortingType;
use oxia_shard::ShardControl;
use oxia_shard::error::ShardError;
use oxia_shard::provider::{
    GrpcReplicationProvider, ReplicateStreamProvider, ReplicationProviderFactory,
};
use oxia_shard::tests::{NAMESPACE, TempDir};
use roble::FileFs;
use tokio::sync::Barrier;

use super::*;
use crate::assignments::Assignments;
use crate::data;
use crate::error::SlotError;
use crate::tests::fixtures::{
    HeldCtl, INSTANCE, Start, TestCtl, TestData, leading, new_data_slot, on_data_slots, stop,
};

/// A slot serves once it has heard from the ctl slot, which names an
/// instance unless the server has initial shards, and the instance never changes.
#[compio::test]
async fn test_data_slot_learn_keeps_the_first_instance() {
    let wal_dir = TempDir::new("data-slot");
    let without_instance = new_data_slot(&wal_dir.0, watch().1, LeaderCount::default());
    assert_eq!(without_instance.status(), SlotStatus::Pending);
    without_instance.learn_instance_id(None);
    assert_eq!(without_instance.status(), SlotStatus::Serving);
    assert_eq!(without_instance.instance_id(), None);

    let bound = new_data_slot(&wal_dir.0, watch().1, LeaderCount::default());
    bound.learn_instance_id(Some("cluster-a".to_owned()));
    bound.learn_instance_id(Some("cluster-b".to_owned()));
    assert_eq!(bound.instance_id(), Some("cluster-a"));
    assert_eq!(format!("{bound:?}"), "DataSlot { status: Serving, .. }");
}

/// What a slot does with an answer that is old by the time that it reads it.
#[compio::test]
async fn test_data_slot_find_slot_races() {
    let check = async |slot_ctx: &SlotContext<TestData>| {
        let director = slot_ctx.local().director();
        let (here, there) = (Some(SlotId::new(0)), Some(SlotId::new(1)));

        // Two calls open the shard: the second finds the one that the first made
        let held = hold_ctl(slot_ctx).await;
        let (mut first, mut second) = (pin!(open(slot_ctx, 1)), pin!(open(slot_ctx, 1)));
        assert!(poll_now(first.as_mut()).is_pending());
        assert!(poll_now(second.as_mut()).is_pending());
        drop(held);
        assert_eq!(first.await, here);
        let made = director.get(1, None).unwrap();
        made.new_term(NAMESPACE, Some(1), None).await.unwrap();
        assert_eq!(second.await, here);
        assert!(Rc::ptr_eq(&director.get(1, None).unwrap(), &made));
        assert_eq!(made.get_status().await.unwrap().term, 1);

        // The shard was deleted since the answer, and is on the other slot: the call asks again
        let held = hold_ctl(slot_ctx).await;
        let mut late = pin!(open(slot_ctx, 1));
        assert!(poll_now(late.as_mut()).is_pending());
        drop(held);
        made.delete(NAMESPACE, 1).await.unwrap();
        TestData::release_shard(slot_ctx, 1).await;
        assert_eq!(open(slot_ctx, 2).await, here);
        assert_eq!(open(slot_ctx, 1).await, there);
        assert_eq!(late.await, there);
        assert!(director.get(1, None).is_err());

        // It was, and the ctl slot, which has answered the call, doesn't know it yet: the call
        // doesn't make the shard from that answer
        let held = hold_ctl(slot_ctx).await;
        let mut late = pin!(open(slot_ctx, 2));
        assert!(poll_now(late.as_mut()).is_pending());
        drop(held);
        let held = hold_ctl(slot_ctx).await;
        let deleted = director.get(2, None).unwrap();
        deleted.delete(NAMESPACE, -1).await.unwrap();
        TestData::release_shard(slot_ctx, 2).await;
        assert!(poll_now(late.as_mut()).is_pending());
        assert!(director.get(2, None).is_err());
        drop(held);
        assert_eq!(late.await, here);
        assert!(!Rc::ptr_eq(&director.get(2, None).unwrap(), &deleted));

        // Another shard was, and the call opens its own all the same
        let held = hold_ctl(slot_ctx).await;
        let mut late = pin!(open(slot_ctx, 3));
        assert!(poll_now(late.as_mut()).is_pending());
        drop(held);
        let deleted = director.get(2, None).unwrap();
        deleted.delete(NAMESPACE, -1).await.unwrap();
        TestData::release_shard(slot_ctx, 2).await;
        assert_eq!(late.await, here);
        assert!(director.get(3, None).is_ok());

        // The shard is placed here, and a call that opens nothing doesn't make it
        assert_eq!(ask(slot_ctx, 4, Some(INSTANCE)).await, on_slot(0));
        let found = TestData::find_or_assign_slot(slot_ctx, 4, None);
        assert_eq!(found.await, here);
        assert!(director.get(4, None).is_err());
    };
    on_data_slot(Start::Bound, check, stop).await;
}

/// A shard on another slot is remembered until it leaves its slot.
#[compio::test]
async fn test_data_slot_find_slot_remembers_the_other_slots() {
    let check = async |slot_ctx: &SlotContext<TestData>| {
        let state = slot_ctx.local();
        let leave = || state.on_message(slot_ctx, ToData::Left(data::Left { shard: 2 }));
        let there = Some(SlotId::new(1));
        open(slot_ctx, 1).await;

        assert_eq!(TestData::recall_slot(slot_ctx, 2), None);
        assert_eq!(open(slot_ctx, 2).await, there);
        assert_eq!(TestData::recall_slot(slot_ctx, 2), there);
        assert!(state.director().get(2, None).is_err());
        leave().await;
        assert_eq!(TestData::recall_slot(slot_ctx, 2), None);

        // It leaves while the answer is on its way: that isn't kept
        let held = hold_ctl(slot_ctx).await;
        let mut call = pin!(open(slot_ctx, 2));
        assert!(poll_now(call.as_mut()).is_pending());
        leave().await;
        drop(held);
        assert_eq!(call.await, there);
        assert_eq!(TestData::recall_slot(slot_ctx, 2), None);
    };
    on_data_slot(Start::Bound, check, stop).await;
}

#[compio::test]
async fn test_data_slot_find_slot_without_a_slot() {
    let unbound = async |slot_ctx: &SlotContext<TestData>| {
        // The slot goes on asking until the server is bound
        assert_eq!(open(slot_ctx, 1).await, None);
        assert_eq!(slot_ctx.local().status(), SlotStatus::Pending);
    };
    on_data_slot(Start::Unbound, unbound, stop).await;

    let check = async |slot_ctx: &SlotContext<TestData>| {
        let state = slot_ctx.local();
        // A call of another instance opens nothing
        let other = Some("cluster-b".to_owned());
        assert_eq!(
            TestData::find_or_assign_slot(slot_ctx, 1, other).await,
            None
        );
        assert_eq!(state.status(), SlotStatus::Serving);
        assert_eq!(state.instance_id(), Some(INSTANCE));

        // The ctl slot stops, and loses the question
        let held = hold_ctl(slot_ctx).await;
        let mut call = pin!(open(slot_ctx, 1));
        assert!(poll_now(call.as_mut()).is_pending());
        held.fail();
        assert_eq!(call.await, None);
        assert_eq!(state.status(), SlotStatus::Closing);
    };
    on_data_slot(Start::Bound, check, async |ctl| {
        let failed = ctl.await.unwrap_err().to_string();
        assert!(failed.contains("slot ctl panicked"), "{failed}");
    })
    .await;
}

#[compio::test]
async fn test_data_slot_fetch_instance_id_asks_once() {
    let check = async |slot_ctx: &SlotContext<TestData>| {
        let fetch = || TestData::fetch_instance_id(slot_ctx);
        assert_eq!(fetch().await, Some(INSTANCE));
        // The ctl slot answers nothing more
        let _held = hold_ctl(slot_ctx).await;
        assert_eq!(poll_now(fetch()), Poll::Ready(Some(INSTANCE)));
    };
    on_data_slot(Start::Bound, check, stop).await;
}

/// The ctl slot hears of a deleted shard, which the slot then forgets.
#[compio::test]
async fn test_data_slot_release_shard() {
    let check = async |slot_ctx: &SlotContext<TestData>| {
        let director = slot_ctx.local().director();
        open(slot_ctx, 1).await;
        let deleted = director.get(1, None).unwrap();
        deleted.delete(NAMESPACE, -1).await.unwrap();

        let held = hold_ctl(slot_ctx).await;
        held.fill();
        let mut release = pin!(TestData::release_shard(slot_ctx, 1));
        assert!(poll_now(release.as_mut()).is_pending());
        assert!(director.get(1, None).is_ok());

        drop(held);
        release.await;
        assert!(director.get(1, None).is_err());
        let instance_id = Some(INSTANCE.to_owned());
        assert_eq!(ask(slot_ctx, 1, None).await, Found::None { instance_id });
    };
    on_data_slot(Start::Bound, check, stop).await;
}

/// A slot that starts once the assignments have come gets the last version of them, and then
/// each new one. It skips those that come while its other tasks keep it busy, but the last.
#[compio::test]
async fn test_data_slot_takes_the_assignments() {
    let wal_dir = TempDir::new("data-slot");
    let (publisher, latest) = watch();
    let publish = |leader| publisher.publish(Arc::new(Assignments::from(leading(leader))));
    for leader in ["server1", "server2"] {
        publish(leader);
    }
    let slot = new_data_slot(&wal_dir.0, latest, LeaderCount::default());
    let assignments = slot.assignments();
    assert!(!assignments.initialized());
    assignments.changed().await;
    assert_eq!(assignments.leader(1), Some(b"server2".to_vec()));

    let mut client = assignments
        .register_for_updates(b"", || unreachable!())
        .unwrap();
    assert_eq!(
        client.next().await,
        Some(leading("server2").encode_to_bytes())
    );
    for leader in ["server3", "server4"] {
        publish(leader);
    }
    assert!(poll_now(client.next()).is_pending());
    assert_eq!(
        client.next().await,
        Some(leading("server4").encode_to_bytes())
    );
    assert!(poll_now(client.next()).is_pending());
}

/// The stop of a slot ends the task that follows the assignments, and waits for a task that outlives
/// its call, without a cut.
#[compio::test]
async fn test_data_slot_stop_waits_for_its_tasks() {
    let check = async |slot_ctx: &SlotContext<TestData>| {
        let state = slot_ctx.local();
        let done = Rc::new(Cell::new(false));
        let change = Rc::clone(&done);
        state.tasks().spawn(async move {
            oxia_rt::sleep(Duration::from_millis(20)).await;
            change.set(true);
        });
        state.stop(slot_ctx).await;
        assert!(done.get());
        assert!(state.tasks().is_closing());
    };
    on_data_slot(Start::Bound, check, stop).await;
}

/// A slot that shuts down makes no shard, closes those that it has, and ends what would keep
/// the ports from closing, with its connections, here one to a follower that doesn't answer. To
/// stop it then does nothing.
#[compio::test]
async fn test_data_slot_shuts_down() {
    let check = async |slot_ctx: &SlotContext<TestData>| {
        let state = slot_ctx.local();
        lead(slot_ctx, 1).await.unwrap();
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let follower = listener.local_addr().unwrap().to_string();
        let replication_provider = state.director().replication_provider();
        let replicate = replication_provider.get_replicate_stream(&follower, NAMESPACE, 1, 1, &[]);
        let mut replicate = pin!(replicate);
        assert!(poll_now(replicate.as_mut()).is_pending());

        let mut changed = pin!(state.assignments().changed());
        assert!(poll_now(changed.as_mut()).is_pending());

        state.on_shutdown(slot_ctx).await;
        assert_eq!(state.status(), SlotStatus::Closing);
        // They close
        assert!(poll_now(changed).is_ready());
        assert_eq!(replicate.await.err().unwrap().code(), Code::Cancelled);
        let closed = state.director().get(1, None).unwrap();
        let error = closed.get_status().await.unwrap_err();
        assert!(matches!(error, ShardError::Closed), "{error}");
        // The ctl slot placed it here, and its answer doesn't have the slot serve again
        assert_eq!(open(slot_ctx, 2).await, None);
        assert!(state.director().get(2, None).is_err());
        assert_eq!(ask(slot_ctx, 2, None).await, on_slot(0));
        assert_eq!(state.status(), SlotStatus::Closing);
        let error = lead(slot_ctx, 1).await.unwrap_err();
        let SlotError::LeadershipFailed { source, .. } = &error else {
            panic!("{error}")
        };
        assert_eq!(source.code(), Code::Unavailable);
        state.stop(slot_ctx).await;
    };
    on_data_slot(Start::Bound, check, stop).await;
}

/// The leaders record their checksums as often as the configuration says, or never.
#[test]
fn test_director_config_takes_the_interval_of_the_checksums() {
    for (seconds, expected) in [(300, Some(Duration::from_secs(300))), (-1, None)] {
        let mut config = Config::default();
        config.scheduler.checksum.interval = oxia_yaml::Duration::from_secs(seconds);
        let replication_provider_factory = ReplicationProviderFactory::default();
        let slot_config =
            DataSlotConfig::new(config, FileFs, replication_provider_factory, watch().1);
        let replication_provider = GrpcReplicationProvider::new(None, String::new);
        let director_config =
            director_config(&slot_config, replication_provider, LeaderCount::default());
        assert_eq!(director_config.checksum_interval, expected);
    }
}

/// Each data slot keeps a part of the memory of the logs, or none when there
/// is too little. Not in Go.
#[test]
fn test_slot_buffer_keeps_a_part_of_the_cache_of_the_logs() {
    let permits = Permits::new(3 << 20);
    let buffer = slot_buffer(&permits);
    assert!(permits.used() > 0);
    drop(buffer);

    let tiny = Permits::new(1024);
    let _buffer = slot_buffer(&tiny);
    assert_eq!(tiny.used(), 0);
}

/// Runs `check` on the first of two data slots, where the ctl slot places the first shard, and
/// then `after`, once they have stopped, with the ctl slot.
async fn on_data_slot(
    start: Start,
    check: impl AsyncFn(&SlotContext<TestData>) + Send + Sync + 'static,
    after: impl AsyncFnOnce(SlotHandle<TestCtl>),
) {
    let check = async move |slot_ctx: &SlotContext<TestData>, _: &Barrier| {
        if slot_ctx.id() == SlotId::new(0) {
            check(slot_ctx).await;
        }
    };
    on_data_slots(start, check, after).await;
}

/// Holds the ctl slot of `slot_ctx`, which then answers nothing.
async fn hold_ctl(slot_ctx: &SlotContext<TestData>) -> HeldCtl {
    HeldCtl::new(slot_ctx.bridge().mailbox(CTL_SLOT)).await
}

/// Opens `shard`, as a call of the server's instance does.
async fn open(slot_ctx: &SlotContext<TestData>, shard: i64) -> Option<SlotId> {
    TestData::find_or_assign_slot(slot_ctx, shard, Some(INSTANCE.to_owned())).await
}

/// The answer of the ctl slot to a question about `shard`, of a call that names `instance_id`, which
/// the data slot learns nothing of.
async fn ask(slot_ctx: &SlotContext<TestData>, shard: i64, instance_id: Option<&str>) -> Found {
    let (reply, found) = oneshot::channel();
    let find = ToCtl::FindOrAssign(FindOrAssign {
        shard,
        instance_id: instance_id.map(str::to_owned),
        reply,
    });
    let ctl = slot_ctx.bridge().mailbox(CTL_SLOT);
    ctl.mail(find).await.unwrap();
    found.await.unwrap()
}

/// The answer for a shard on `slot`.
fn on_slot(slot: u32) -> Found {
    Found::Slot {
        slot: SlotId::new(slot),
        instance_id: Some(INSTANCE.to_owned()),
    }
}

/// Has the slot lead `shard`, as the ctl slot asks for an initial one.
async fn lead(slot_ctx: &SlotContext<TestData>, shard: i64) -> Result<(), SlotError> {
    let (reply, led) = oneshot::channel();
    let initial_shards = InitialShards {
        count: 1,
        key_sorting: KeySortingType::HIERARCHICAL,
        notifications_enabled: true,
    };
    let message = ToData::Lead(data::Lead {
        shards: vec![shard],
        initial_shards,
        reply,
    });
    slot_ctx.local().on_message(slot_ctx, message).await;
    led.await.unwrap()
}
