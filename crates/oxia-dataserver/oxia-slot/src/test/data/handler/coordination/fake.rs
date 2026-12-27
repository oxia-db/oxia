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

//! A director whose one shard keeps what the calls give it, and answers what the test chose: the
//! messages of the calls are checked against it, whole.

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;

use grpc_compio::server::{SlotContext, Slots};
use oxia_proto::io::oxia::proto::v1::__buffa::view::{
    ListRequestView, RangeScanRequestView, ReadRequestView,
};
use oxia_proto::io::oxia::proto::v1::{WriteRequest, WriteResponse};
use oxia_shard::error::ShardError;
use oxia_shard::{
    FencedHead, Gets, Keys, Leadership, NewFollower, NewTermConfig, Notifications, Promise,
    Records, Role, SequenceUpdates, Shard, ShardControl, ShardDirector, ShardReader,
    ShardReplication, ShardSession, ShardStatus, ShardWriter, SplitRange,
};
use oxia_stream::{Replies, Requests};
use roble::sim::SimFs;

use crate::DataSlot;
use crate::data::data::tests::slot_of;
use crate::data::handler::CoordinationService;
use crate::tests::fixtures::no_routes;

pub(super) type FakeService = CoordinationService<FakeDirector>;

/// Runs `test` on the service of a slot with the shard.
pub(super) async fn with_fake_shard(
    test: impl AsyncFn(&FakeService, &FakeShard) + Send + Sync + 'static,
) {
    let test = Arc::new(test);
    let slots = Slots::new("data", 1)
        .mailbox(|_: SlotContext| slot_of(FakeDirector::default()))
        .add_server(move |slot_ctx: SlotContext<DataSlot<FakeDirector>>| {
            let test = Arc::clone(&test);
            async move {
                let shard = Rc::clone(&slot_ctx.local().director.0);
                test(&CoordinationService::new(slot_ctx), &shard).await;
                no_routes()
            }
        })
        .serve();
    slots.ready().await.unwrap();
    slots.shutdown();
    slots.await.unwrap();
}

/// The director of the one shard.
#[derive(Default)]
pub(super) struct FakeDirector(Rc<FakeShard>);

impl ShardDirector for FakeDirector {
    type Shard = FakeShard;

    fn get(&self, _: i64, _: Option<Role>) -> Result<Rc<FakeShard>, ShardError> {
        Ok(Rc::clone(&self.0))
    }

    fn get_or_create(&self, _: i64) -> Result<Rc<FakeShard>, ShardError> {
        Ok(Rc::clone(&self.0))
    }

    fn remove(&self, _: i64) {}

    async fn close(&self) {}
}

/// What the last call of each kind gave the shard, and what it answers.
#[derive(Default)]
pub(super) struct FakeShard {
    pub(super) config: RefCell<Option<NewTermConfig>>,
    pub(super) head: RefCell<Option<FencedHead>>,
    pub(super) leadership: RefCell<Option<Leadership>>,
    pub(super) follower: RefCell<Option<NewFollower>>,
    pub(super) status: RefCell<Option<ShardStatus>>,
}

impl ShardControl for FakeShard {
    async fn new_term(
        &self,
        _: &str,
        _: Option<i64>,
        config: Option<NewTermConfig>,
    ) -> Result<FencedHead, ShardError> {
        self.config.replace(config);
        self.head.borrow().clone().ok_or(ShardError::NotMember)
    }

    async fn become_leader(&self, _: &str, leadership: Leadership) -> Result<(), ShardError> {
        self.leadership.replace(Some(leadership));
        Ok(())
    }

    async fn add_follower(&self, new_follower: NewFollower) -> Result<(), ShardError> {
        self.follower.replace(Some(new_follower));
        Ok(())
    }

    async fn remove_observer(&self, _: i64, _: &str, _: i64) -> Result<(), ShardError> {
        unimplemented!()
    }

    async fn freeze(&self, _: i64, _: bool) -> Result<i64, ShardError> {
        unimplemented!()
    }

    async fn get_status(&self) -> Result<ShardStatus, ShardError> {
        self.status.borrow().clone().ok_or(ShardError::NotMember)
    }

    async fn delete(&self, _: &str, _: i64) -> Result<(), ShardError> {
        unimplemented!()
    }
}

impl Shard for FakeShard {
    fn id(&self) -> i64 {
        1
    }

    async fn close(&self) -> Result<(), ShardError> {
        Ok(())
    }
}

impl ShardWriter for FakeShard {
    async fn write(&self, _: WriteRequest) -> Result<Promise<WriteResponse>, ShardError> {
        unimplemented!()
    }

    async fn write_stream<E: From<ShardError>>(
        &self,
        _: impl AsyncFnMut() -> Result<Option<WriteRequest>, E>,
        _: impl AsyncFnMut(WriteResponse) -> Result<(), E>,
    ) -> Result<(), E> {
        unimplemented!()
    }
}

impl ShardReader for FakeShard {
    type Fs = SimFs;

    async fn read<'request>(
        &self,
        _: &'request ReadRequestView<'request>,
    ) -> Result<Gets<'request, SimFs>, ShardError> {
        unimplemented!()
    }

    async fn list(&self, _: &ListRequestView<'_>) -> Result<Keys<SimFs>, ShardError> {
        unimplemented!()
    }

    async fn range_scan(&self, _: &RangeScanRequestView<'_>) -> Result<Records<SimFs>, ShardError> {
        unimplemented!()
    }

    async fn sequence_updates(&self, _: &[u8]) -> Result<SequenceUpdates, ShardError> {
        unimplemented!()
    }

    async fn notifications(&self, _: Option<i64>) -> Result<Notifications<SimFs>, ShardError> {
        unimplemented!()
    }
}

impl ShardSession for FakeShard {
    async fn create_session(&self, _: u32, _: &[u8]) -> Result<i64, ShardError> {
        unimplemented!()
    }

    async fn keep_alive(&self, _: i64) -> Result<(), ShardError> {
        unimplemented!()
    }

    async fn close_session(&self, _: i64) -> Result<(), ShardError> {
        unimplemented!()
    }
}

impl ShardReplication for FakeShard {
    async fn truncate(&self, _: &str, _: i64, _: i64) -> Result<i64, ShardError> {
        unimplemented!()
    }

    async fn append_entries(
        &self,
        _: &str,
        _: i64,
        _: Option<SplitRange>,
        _: Requests,
        _: Replies,
    ) -> Result<(), ShardError> {
        unimplemented!()
    }

    async fn install_snapshot(
        &self,
        _: &str,
        _: i64,
        _: Option<SplitRange>,
        _: Requests,
        _: Replies,
    ) -> Result<(), ShardError> {
        unimplemented!()
    }
}
