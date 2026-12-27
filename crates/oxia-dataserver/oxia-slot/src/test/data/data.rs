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

//! The tests of a data slot, on real slots of grpc-compio, joined to a real ctl slot.

use std::cell::Cell;
use std::net::{Ipv4Addr, TcpListener};
use std::pin::pin;
use std::time::Duration;

use buffa::Message;
use grpc_compio::routing::SlotId;
use oxia_async::watch;
use oxia_config::{Config, InitialShards};
use oxia_db::tests::poll_now;
use oxia_error::Code;
use oxia_proto::replication::KeySortingType;
use oxia_shard::ShardControl;
use oxia_shard::error::ShardError;
use oxia_shard::replication::{
    GrpcReplicationProvider, ReplicateStreamProvider, ReplicationProviderFactory,
};
use oxia_shard::tests::{NAMESPACE, TempDir};
use roble::FileFs;
use tokio::sync::{Barrier, oneshot};

use super::*;
use crate::assignments::Assignments;
use crate::error::SlotError;
use crate::tests::fixtures::{
    INSTANCE, Start, TestData, delete_shard, find_slot, hold_ctl, leading, new_data_slot,
    on_data_slot, on_data_slots, stop,
};

/// A slot whose shards `director` has, which it doesn't make itself.
pub(in crate::data) fn slot_of<D: ShardDirector>(director: D) -> DataSlot<D> {
    DataSlot {
        tasks: Rc::new(Tasks::new(CancellationToken::new())),
        instance_id: Arc::default(),
        director: Rc::new(director),
        assignments: Rc::new(SlotAssignments::new()),
    }
}

/// Every data slot has the instance of the server from its start, without the ctl slot, and none if
/// no handshake has bound it.
#[compio::test]
async fn test_data_slot_instance_id() {
    for (start, instance_id) in [(Start::Bound, Some(INSTANCE)), (Start::Unbound, None)] {
        let check = async move |slot_ctx: &SlotContext<TestData>, steps: &Barrier| {
            let is_first = slot_ctx.id() == SlotId::new(0);
            let _held = match is_first {
                true => Some(hold_ctl(slot_ctx).await),
                false => None,
            };
            steps.wait().await;
            assert_eq!(ServerInstance::instance_id(slot_ctx), instance_id);
            let debug = format!("{:?}", slot_ctx.local());
            assert_eq!(debug, "DataSlot { closing: false, .. }");
            assert!(!ServerInstance::is_closing(slot_ctx));
            steps.wait().await;
        };
        on_data_slots(start, check, stop).await;
    }
}

/// The ctl slot hears of a deleted shard, which the slot then forgets.
#[compio::test]
async fn test_data_slot_forgets_a_deleted_shard() {
    let check = async |slot_ctx: &SlotContext<TestData>| {
        let director = &slot_ctx.local().director;
        find_slot(slot_ctx, 1, true).await.unwrap();
        let shard = director.get_or_create(1, NAMESPACE).unwrap();

        let held = hold_ctl(slot_ctx).await;
        held.fill();
        let mut deleting = pin!(delete_shard(slot_ctx, 1, -1));
        let waited = oxia_rt::timeout(Duration::from_millis(100), deleting.as_mut()).await;
        waited.unwrap_err();
        // Its files are gone, and it refuses the calls
        assert!(shard.get_status().await.is_err());
        assert!(director.get(1, None).is_ok());

        drop(held);
        deleting.await;
        assert!(director.get(1, None).is_err());
        assert_eq!(find_slot(slot_ctx, 1, false).await, Some(SlotId::new(0)));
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
    let ctx = CancellationToken::new();
    let slot = new_data_slot(
        ctx,
        &wal_dir.0,
        latest,
        Arc::default(),
        LeaderCount::default(),
    );
    let assignments = &slot.assignments;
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
        state.tasks.spawn(async move {
            oxia_rt::sleep(Duration::from_millis(20)).await;
            change.set(true);
        });
        state.stop(slot_ctx).await;
        assert!(done.get());
        assert!(state.tasks.is_closing());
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
        let replication_provider = state.director.replication_provider();
        let replicate = replication_provider.get_replicate_stream(&follower, NAMESPACE, 1, 1, &[]);
        let mut replicate = pin!(replicate);
        assert!(poll_now(replicate.as_mut()).is_pending());

        let mut changed = pin!(state.assignments.changed());
        assert!(poll_now(changed.as_mut()).is_pending());

        state.on_shutdown(slot_ctx).await;
        assert!(state.tasks.is_closing());
        // They close
        assert!(poll_now(changed).is_ready());
        assert_eq!(replicate.await.err().unwrap().code(), Code::Cancelled);
        let closed = state.director.get(1, None).unwrap();
        let error = closed.get_status().await.unwrap_err();
        assert!(matches!(error, ShardError::Closed), "{error}");
        // The ctl slot places it here, and the call for it doesn't have the slot serve again
        assert_eq!(find_slot(slot_ctx, 2, true).await, Some(SlotId::new(0)));
        let error = state.director.get_or_create(2, NAMESPACE).unwrap_err();
        assert!(matches!(error, ShardError::Closed), "{error}");
        assert!(state.director.get(2, None).is_err());
        assert_eq!(find_slot(slot_ctx, 2, false).await, Some(SlotId::new(0)));
        assert!(state.tasks.is_closing());
        // It gives no answer: the ctl slot takes it for one that has stopped
        let error = lead(slot_ctx, 1).await.unwrap_err();
        assert!(matches!(error, SlotError::SlotStopped), "{error}");
        state.stop(slot_ctx).await;
    };
    on_data_slot(Start::Bound, check, stop).await;
}

/// Each data slot keeps a part of the memory of the logs, or none when there
/// is too little. Not in Go.
#[compio::test]
async fn test_data_slot_keeps_a_part_of_the_cache_of_the_logs() {
    for (cache_size, keeps) in [(3 << 20, true), (1024, false)] {
        let mut config = Config::default();
        config.storage.wal.cache_size_bytes = cache_size;
        let factory = ReplicationProviderFactory::<GrpcReplicationProvider>::default();
        let slot_config = DataSlotConfig::new(config, FileFs, factory);
        let (shared, _) = SharedState::new(&slot_config, Arc::default());
        let permits = shared.log_buffer_permits.clone();
        assert_eq!(permits.used(), 0);
        let slot = DataSlot::new(
            CancellationToken::new(),
            &slot_config,
            &shared,
            LeaderCount::default(),
        );
        assert_eq!(permits.used() > 0, keeps, "{cache_size}");
        drop(slot);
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
    let message = LeadShards {
        shards: vec![shard],
        initial_shards,
        reply,
    };
    slot_ctx.local().on_message(slot_ctx, message).await;
    led.await.unwrap_or(Err(SlotError::SlotStopped))
}
