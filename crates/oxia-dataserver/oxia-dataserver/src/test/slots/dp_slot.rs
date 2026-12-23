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
use super::{Crash, DpParts, DpSlot, InstanceId};
use crate::slots::messages::SlotStatus;
use crate::slots::tests::fixtures::{FakeShard, drop_call, run, serving};
use oxia_dsdp::assignment::ShardAssignmentsDispatcher;
use roble::FileFs;
use std::rc::Rc;

fn slot(runtime: &oxia_rt::Runtime) -> DpSlot<FakeShard, FileFs> {
    let parts = DpParts {
        new_shard: Box::new(serving(drop_call)),
        close: None,
        lead: None,
    };
    let assignments = Rc::new(ShardAssignmentsDispatcher::new());
    let crash = Rc::new(Crash::default());
    DpSlot::new(
        runtime.clone(),
        crash,
        assignments,
        InstanceId::default(),
        parts,
    )
}

/// A slot serves once it has heard from the control slot, which names an
/// instance unless the server is standalone, and the instance never changes.
#[test]
fn test_dp_slot_learn_keeps_the_first_instance() {
    run(|runtime| async move {
        let standalone = slot(&runtime);
        assert_eq!(standalone.status(), SlotStatus::Pending);
        standalone.learn(None);
        assert_eq!(standalone.status(), SlotStatus::Serving);
        assert_eq!(standalone.instance_id(), None);

        let bound = slot(&runtime);
        bound.learn(Some("cluster-a".to_owned()));
        bound.learn(Some("cluster-b".to_owned()));
        assert_eq!(bound.instance_id(), Some("cluster-a"));
        assert!(!bound.is_unavailable());
        let debug = "DpSlot { status: Serving, shards: Shards { running: [], .. }, .. }";
        assert_eq!(format!("{bound:?}"), debug);
    });
}
