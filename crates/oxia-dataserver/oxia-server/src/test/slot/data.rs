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

//! The tests of a data slot, on a real slot of grpc-compio, whose ctl slot
//! answers from a script.

use std::net::{Ipv4Addr, SocketAddr, TcpListener};
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use grpc_compio::BoxError;
use grpc_compio::server::{Routes, Server, Slot as SingleSlot, SlotBridge, Slots};
use oxia_async::watch;
use oxia_db::tests::poll_now;
use oxia_error::{Code, ProtocolError};
use oxia_proto::replication::KeySortingType;
use oxia_rt::Runtime;
use roble::FileFs;
use roble::sim::SimFs;
use tokio::sync::{Mutex, Semaphore, mpsc};

use super::*;
use crate::service::tests::fixtures::leading;
use oxia_shard::rpc::{ReplicateStreamProvider, ReplicationRpcProvider};
use oxia_shard::tests::{Env, NAMESPACE, simulate};

/// A shard on the data slot 1.
const FAR: i64 = 8;

/// A shard whose question the ctl slot drops, as it does when it stops.
const LOST: i64 = 9;

/// A shard on no slot.
const NOWHERE: i64 = 10;

/// A shard asked for before a handshake has bound the server.
const UNBOUND: i64 = 11;

const INSTANCE: &str = "cluster-a";

/// A ctl slot that has every shard on the data slot 0, but for those above. It
/// answers once a test gives it a permit.
struct Ctl {
    answers: Arc<Semaphore>,
    left: mpsc::UnboundedSender<i64>,
}

type Slot = DataSlot<SimFs, ReplicationRpcProvider, Ctl>;

impl Mailbox for Ctl {
    type Message = ToCtl;

    async fn on_message(&self, _: &SlotContext<Self>, message: ToCtl) {
        let (shard, reply) = match message {
            ToCtl::Find { shard, reply, .. } => (shard, reply),
            ToCtl::Left { shard } => return self.left.send(shard).unwrap(),
            message => unreachable!("no call of a data slot sends {message:?}"),
        };
        let found = match shard {
            LOST => return,
            UNBOUND => Found::NotInitialized,
            NOWHERE | NO_SHARD => Found::None {
                instance_id: Some(INSTANCE.to_owned()),
            },
            _ => Found::Slot {
                slot: SlotId::new(u32::from(shard == FAR)),
                instance_id: None,
            },
        };
        self.answers.acquire().await.unwrap().forget();
        reply.send(found).unwrap();
    }
}

impl Bridged for Ctl {
    type Peer = Slot;
}

/// The test's side of the ctl slot.
#[derive(Clone)]
struct Script {
    answers: Arc<Semaphore>,
    /// The shards that the data slot said to have left it.
    left: Arc<Mutex<mpsc::UnboundedReceiver<i64>>>,
}

/// Runs `check` on a data slot, joined to a ctl slot.
fn on_data_slot(check: impl AsyncFn(&SlotContext<Slot>, &Script) + Send + Sync + 'static) {
    let check = Arc::new(check);
    Runtime::block_on_compio(|_| async {
        let answers = Arc::new(Semaphore::new(0));
        let (left, leaving) = mpsc::unbounded_channel();
        let script = Script {
            answers: Arc::clone(&answers),
            left: Arc::new(Mutex::new(leaving)),
        };
        let mail = SlotBridge::<Ctl, Slot>::new();
        let data = Slots::new("data", 1)
            .mailbox(|_: SlotContext| {
                let runtime = Runtime::compio();
                let director = Env::new(runtime.clone()).director;
                Slot::new(runtime, director, watch().1, InstanceId::default())
            })
            .bridge(&mail)
            .add_server(move |slot_ctx: SlotContext<Slot>| {
                let (check, script) = (Arc::clone(&check), script.clone());
                async move {
                    check(&slot_ctx, &script).await;
                    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
                    Ok::<_, BoxError>(
                        Server::builder()
                            .listen(address)
                            .add_routes(Routes::default()),
                    )
                }
            })
            .serve();
        let ctl = SingleSlot::new("ctl")
            .mailbox(move |_: SlotContext| Ctl {
                answers: Arc::clone(&answers),
                left: left.clone(),
            })
            .bridge(&mail)
            .serve();
        data.ready().await.unwrap();
        data.shutdown();
        data.await.unwrap();
        ctl.shutdown();
        ctl.await.unwrap();
    })
    .unwrap();
}

/// Has the slot lead `shards`, as the ctl slot of a standalone server asks.
async fn lead(slot_ctx: &SlotContext<Slot>, shards: Vec<i64>) -> Result<(), CtlError> {
    let (reply, led) = oneshot::channel();
    let message = ToData::Lead {
        shards,
        key_sorting: KeySortingType::HIERARCHICAL,
        notifications_enabled: true,
        reply,
    };
    slot_ctx.local().on_message(slot_ctx, message).await;
    led.await.unwrap()
}

/// A slot serves once it has heard from the ctl slot, which names an
/// instance unless the server is standalone, and the instance never changes.
#[test]
fn test_data_slot_learn_keeps_the_first_instance() {
    simulate(async |env| {
        let slot = || {
            let (runtime, director) = (Runtime::compio(), Rc::clone(&env.director));
            Slot::new(runtime, director, watch().1, InstanceId::default())
        };
        let standalone = slot();
        assert_eq!(standalone.status(), SlotStatus::Pending);
        standalone.learn_instance_id(None);
        assert_eq!(standalone.status(), SlotStatus::Serving);
        assert_eq!(standalone.instance_id(), None);

        let bound = slot();
        bound.learn_instance_id(Some("cluster-a".to_owned()));
        bound.learn_instance_id(Some("cluster-b".to_owned()));
        assert_eq!(bound.instance_id(), Some("cluster-a"));
        assert_eq!(format!("{bound:?}"), "DataSlot { status: Serving, .. }");
    });
}

/// What a slot does with an answer that is old by the time that it reads it.
#[test]
fn test_data_slot_find_slot_races() {
    on_data_slot(async |slot_ctx, script| {
        let answers = &script.answers;
        let find = |shard| Slot::find_slot(slot_ctx, shard, true, None);
        let here = Some(slot_ctx.id());
        let director = slot_ctx.local().director();

        // Two calls open the shard: the second finds the one that the first made
        let (mut first, mut second) = (pin!(find(1)), pin!(find(1)));
        assert!(poll_now(first.as_mut()).is_pending());
        assert!(poll_now(second.as_mut()).is_pending());
        answers.add_permits(2);
        assert_eq!(first.await, here);
        let made = director.get(1).unwrap();
        made.new_term(NAMESPACE, 1, None).await.unwrap();
        assert_eq!(second.await, here);
        assert!(Rc::ptr_eq(&director.get(1).unwrap(), &made));
        assert_eq!(made.get_status().await.unwrap().term, 1);

        // A shard was deleted since the question: the call asks again
        let mut call = pin!(find(2));
        assert!(poll_now(call.as_mut()).is_pending());
        director.remove(1);
        answers.add_permits(2);
        assert_eq!(call.await, here);
        assert!(director.get(2).is_ok());
        assert_eq!(answers.available_permits(), 0);

        // It left since, and the call opens nothing
        answers.add_permits(1);
        assert_eq!(Slot::find_slot(slot_ctx, 3, false, None).await, here);
        assert!(director.get(3).is_err());
    });
}

/// A shard on another slot is remembered until it leaves its slot.
#[test]
fn test_data_slot_find_slot_remembers_the_other_slots() {
    on_data_slot(async |slot_ctx, script| {
        let answers = &script.answers;
        let find = || Slot::find_slot(slot_ctx, FAR, true, None);
        let leave = || {
            let state = slot_ctx.local();
            state.on_message(slot_ctx, ToData::Left { shard: FAR })
        };
        let far = Some(SlotId::new(1));
        let state = slot_ctx.local();

        answers.add_permits(1);
        assert_eq!(state.recall_slot(FAR), None);
        assert_eq!(find().await, far);
        assert_eq!(state.recall_slot(FAR), far);
        assert!(state.director().get(FAR).is_err());
        leave().await;
        assert_eq!(state.recall_slot(FAR), None);

        // It leaves while the answer is on its way: that isn't kept
        let mut call = pin!(find());
        assert!(poll_now(call.as_mut()).is_pending());
        leave().await;
        answers.add_permits(1);
        assert_eq!(call.await, far);
        assert_eq!(state.recall_slot(FAR), None);
    });
}

#[test]
fn test_data_slot_find_slot_without_a_slot() {
    on_data_slot(async |slot_ctx, script| {
        let find = |shard| Slot::find_slot(slot_ctx, shard, true, None);
        let state = slot_ctx.local();
        script.answers.add_permits(2);

        // The slot goes on asking until the server is bound
        assert_eq!(find(UNBOUND).await, None);
        assert_eq!(state.status(), SlotStatus::Pending);
        assert_eq!(find(NOWHERE).await, None);
        assert_eq!(state.status(), SlotStatus::Serving);
        assert_eq!(state.instance_id(), Some(INSTANCE));

        // The ctl slot has stopped
        assert_eq!(find(LOST).await, None);
        assert_eq!(state.status(), SlotStatus::Closing);
    });
}

#[test]
fn test_data_slot_fetch_instance_id_asks_once() {
    on_data_slot(async |slot_ctx, script| {
        script.answers.add_permits(1);
        for _ in 0..2 {
            let instance_id = Slot::fetch_instance_id(slot_ctx).await;
            assert_eq!(instance_id, Some(INSTANCE));
        }
    });
}

/// The ctl slot hears of a deleted shard, which the slot then forgets.
#[test]
fn test_data_slot_release_shard() {
    on_data_slot(async |slot_ctx, script| {
        let director = slot_ctx.local().director();
        let deleted = director.create(1).unwrap();
        deleted.delete(NAMESPACE, -1).await.unwrap();
        assert!(director.get(1).is_ok());

        Slot::release_shard(slot_ctx, 1).await;
        assert!(director.get(1).is_err());
        assert_eq!(director.removed(), 1);
        assert_eq!(script.left.lock().await.recv().await, Some(1));
    });
}

/// A slot that starts once the assignments have come gets the last version of them, and then
/// each new one. It skips those that come while its other tasks keep it busy, but the last.
#[test]
fn test_data_slot_takes_the_assignments() {
    simulate(async |env| {
        let (publisher, latest) = watch();
        let publish = |leader| publisher.publish(Arc::new(Assignments::from(leading(leader))));
        for leader in ["server1", "server2"] {
            publish(leader);
        }
        let (runtime, director) = (Runtime::compio(), Rc::clone(&env.director));
        let slot = Slot::new(runtime, director, latest, InstanceId::default());
        let assignments = slot.assignments();
        assert!(!assignments.initialized());
        assignments.changed().await;
        assert_eq!(assignments.leader(1), Some(b"server2".to_vec()));

        let mut client = assignments.register_for_updates(b"", None).unwrap();
        assert_eq!(client.next().await, Some(leading("server2")));
        for leader in ["server3", "server4"] {
            publish(leader);
        }
        assert!(poll_now(client.next()).is_pending());
        assert_eq!(client.next().await, Some(leading("server4")));
        assert!(poll_now(client.next()).is_pending());
    });
}

/// Each shard leads in a new term, until one fails: here at the last term.
#[test]
fn test_data_slot_leads_the_shards_of_a_standalone_server() {
    on_data_slot(async |slot_ctx, _| {
        let director = slot_ctx.local().director();
        let shard = |id| director.get(id).unwrap();
        let term_of = async |id| shard(id).get_status().await.unwrap().term;
        lead(slot_ctx, vec![1, 2]).await.unwrap();
        let term = term_of(1).await;
        assert_eq!(term_of(2).await, term);
        lead(slot_ctx, vec![1]).await.unwrap();
        assert_eq!(term_of(1).await, term + 1);

        let second = shard(2);
        second.new_term(NAMESPACE, i64::MAX, None).await.unwrap();
        let error = lead(slot_ctx, vec![1, 2, 3]).await.unwrap_err();
        let CtlError::Lead { shard, source } = &error else {
            panic!("{error}")
        };
        assert_eq!(*shard, 2);
        let protocol = ProtocolError::from_status(source);
        assert_eq!(protocol, Some(ProtocolError::InvalidTerm));
        let message = error.to_string();
        assert!(message.starts_with("failed to lead shard 2: "), "{message}");
        assert_eq!(term_of(1).await, term + 2);
        assert!(director.get(3).is_err());
    });
}

/// A slot that shuts down makes no shard, closes those that it has, and ends what would keep
/// the ports from closing, with its connections, here one to a follower that doesn't answer. To
/// stop it then does nothing.
#[test]
fn test_data_slot_shuts_down() {
    on_data_slot(async |slot_ctx, script| {
        let state = slot_ctx.local();
        lead(slot_ctx, vec![1]).await.unwrap();
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let follower = listener.local_addr().unwrap().to_string();
        let rpc = state.director().rpc();
        let replicate = rpc.get_replicate_stream(&follower, NAMESPACE, 1, 1, &[]);
        let mut replicate = pin!(replicate);
        assert!(poll_now(replicate.as_mut()).is_pending());

        state.on_shutdown(slot_ctx).await;
        assert_eq!(state.status(), SlotStatus::Closing);
        assert!(state.assignments().is_closed());
        assert_eq!(replicate.await.err().unwrap().code(), Code::Cancelled);
        let closed = state.director().get(1).unwrap();
        let error = closed.get_status().await.unwrap_err();
        assert!(matches!(error, ShardError::Closed), "{error}");
        script.answers.add_permits(1);
        assert_eq!(Slot::find_slot(slot_ctx, 2, true, None).await, None);
        // The answer of the ctl slot doesn't have it serve again
        assert_eq!(state.status(), SlotStatus::Closing);
        let error = lead(slot_ctx, vec![1]).await.unwrap_err();
        assert!(
            matches!(&error, CtlError::Lead { source, .. } if source.code() == Code::Unavailable),
            "{error}"
        );
        state.stop(slot_ctx).await;
    });
}

/// The leaders record their checksums as often as the options say, or never.
#[test]
fn test_slot_factory_takes_the_interval_of_the_checksums() {
    for (seconds, expected) in [(300, Some(Duration::from_secs(300))), (-1, None)] {
        let mut options = Options::default();
        options.scheduler.checksum.interval = oxia_config::Duration::from_secs(seconds);
        let new_rpc = |_: &Runtime, _| ReplicationRpcProvider::new(None, String::new);
        let factory = SlotFactory::new(options, FileFs, Box::new(new_rpc));
        let rpc = ReplicationRpcProvider::new(None, String::new);
        let config = factory.director_config(&Runtime::compio(), rpc);
        assert_eq!(config.checksum_interval, expected);
    }
}

/// The logs cache their entries in the memory of `storage.wal.cacheSizeMB`,
/// of which each core keeps a part, or none when there is too little. Not in
/// Go.
#[test]
fn test_slot_factory_sizes_the_cache_of_the_logs() {
    let mut options = Options::default();
    options.storage.wal.cache_size_mb = 3;
    let new_rpc = |_: &Runtime, _| ReplicationRpcProvider::new(None, String::new);
    let factory = SlotFactory::new(options, FileFs, Box::new(new_rpc), watch().1);
    let permits = &factory.permits;
    assert_eq!(permits.memory_limit(), 3 << 20);
    let buffer = slot_buffer(permits);
    assert!(permits.used() > 0);
    drop(buffer);

    let tiny = Permits::new(1024);
    let _buffer = slot_buffer(&tiny);
    assert_eq!(tiny.used(), 0);
}
