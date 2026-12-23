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
use std::rc::Rc;

use std::net::{Ipv4Addr, SocketAddr};
use std::pin::pin;
use std::sync::Arc;

use grpc_compio::BoxError;
use grpc_compio::server::{HttpServer, SlotBridge, Slots};
use oxia_db::tests::poll_now;
use oxia_rt::Runtime;
use roble::sim::SimFs;
use tokio::sync::Semaphore;

use super::*;
use crate::controller::shard_director::tests::{Env, simulate};
use crate::rpc::rpc_provider::ReplicationRpcProvider;

/// A ctl slot that has every shard on the data slot 0, but for [`FAR`] and
/// [`LOST`]. It answers once a test gives it a permit.
struct Ctl(Arc<Semaphore>);

/// A shard on the data slot 1.
const FAR: i64 = 8;

/// A shard whose question the ctl slot drops, as it does when it stops.
const LOST: i64 = 9;

type Slot = DataSlot<SimFs, ReplicationRpcProvider, Ctl>;

impl Mailbox for Ctl {
    type Message = ToCtl;

    async fn on_message(&self, _: &SlotContext<Self>, message: ToCtl) {
        if let ToCtl::Find { shard, reply, .. } = message
            && shard != LOST
        {
            let found = Found::Slot {
                slot: SlotId::new(u32::from(shard == FAR)),
                instance_id: None,
            };
            self.0.acquire().await.unwrap().forget();
            reply.send(found).unwrap();
        }
    }
}

impl Bridged for Ctl {
    type Peer = Slot;
}

/// A slot serves once it has heard from the ctl slot, which names an
/// instance unless the server is standalone, and the instance never changes.
#[test]
fn test_data_slot_learn_keeps_the_first_instance() {
    simulate(async |env| {
        let slot = || {
            let director = Rc::clone(&env.director);
            Slot::new(director, Rc::default(), InstanceId::default())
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
    async fn check(
        slot_ctx: SlotContext<Slot>,
        answers: Arc<Semaphore>,
    ) -> Result<HttpServer, BoxError> {
        let find = |shard| Slot::find_slot(&slot_ctx, shard, true, None);
        let here = Some(slot_ctx.id());
        let director = slot_ctx.local().director();

        // Two calls open the shard: the second finds the one that the first made
        let (mut first, mut second) = (pin!(find(1)), pin!(find(1)));
        assert!(poll_now(first.as_mut()).is_pending());
        assert!(poll_now(second.as_mut()).is_pending());
        answers.add_permits(2);
        assert_eq!(first.await, here);
        let made = director.get(1).unwrap();
        assert_eq!(second.await, here);
        assert!(Rc::ptr_eq(&made, &director.get(1).unwrap()));

        // A shard was deleted since the question: the call asks again
        let mut call = pin!(find(2));
        assert!(poll_now(call.as_mut()).is_pending());
        director.remove(1);
        answers.add_permits(2);
        assert_eq!(call.await, here);
        assert!(director.get(2).is_some());

        // It left since, and the call opens nothing
        answers.add_permits(1);
        assert_eq!(Slot::find_slot(&slot_ctx, 3, false, None).await, here);
        assert!(director.get(3).is_none());

        // A shard on another slot: remembered until it leaves its slot
        let far = Some(SlotId::new(1));
        let state = slot_ctx.local();
        answers.add_permits(1);
        assert_eq!(state.recall_slot(FAR), None);
        assert_eq!(find(FAR).await, far);
        assert_eq!(state.recall_slot(FAR), far);
        state
            .on_message(&slot_ctx, ToData::Left { shard: FAR })
            .await;
        assert_eq!(state.recall_slot(FAR), None);
        // It leaves while the answer is on its way: that isn't kept
        let mut call = pin!(find(FAR));
        assert!(poll_now(call.as_mut()).is_pending());
        state
            .on_message(&slot_ctx, ToData::Left { shard: FAR })
            .await;
        answers.add_permits(1);
        assert_eq!(call.await, far);
        assert_eq!(state.recall_slot(FAR), None);

        assert_eq!(find(LOST).await, None);
        assert_eq!(slot_ctx.local().status(), SlotStatus::Closing);
        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        Ok(HttpServer::builder().listen(address))
    }

    Runtime::block_on_compio(|_| async {
        let answers = Arc::new(Semaphore::new(0));
        let given = Arc::clone(&answers);
        let mail = SlotBridge::<Ctl, Slot>::new();
        let data = Slots::new("data", 1)
            .mailbox(|_: SlotContext| {
                let director = Env::new(Runtime::compio()).director;
                Slot::new(director, Rc::default(), InstanceId::default())
            })
            .bridge(&mail)
            .add_server(move |slot_ctx| check(slot_ctx, Arc::clone(&given)))
            .serve();
        let ctl = grpc_compio::server::Slot::new("ctl")
            .mailbox(move |_: SlotContext| Ctl(Arc::clone(&answers)))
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
