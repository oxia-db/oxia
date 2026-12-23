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

use grpc_compio::server::{Bridged, Mailbox, SlotContext};
use roble::sim::SimFs;

use super::{DataSlot, InstanceId};
use crate::controller::shard_director::tests::simulate;
use crate::rpc::rpc_provider::ReplicationRpcProvider;
use oxia_dsapi::messages::{SlotStatus, ToCtl};

/// A ctl slot that nothing runs.
struct Ctl;

type Slot = DataSlot<SimFs, ReplicationRpcProvider, Ctl>;

impl Mailbox for Ctl {
    type Message = ToCtl;

    async fn on_message(&self, _: &SlotContext<Self>, _: ToCtl) {}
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
