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
use grpc_compio::routing::SlotId;
use roble::FileFs;

use super::ControlSlot;
use crate::manifest::Manifest;
use oxia_dsdp::rpc::rpc_provider::ReplicationRpcProvider;
use oxia_dsdp::slot::{Found, SlotStatus};
use oxia_rt::Runtime;

type Control = ControlSlot<FileFs, ReplicationRpcProvider>;

fn run<F: Future<Output = ()>>(test: impl FnOnce(Runtime) -> F) {
    Runtime::block_on_compio(test).expect("compio starts");
}

fn on(slot: u32, instance_id: Option<&str>) -> Found {
    Found::Slot {
        slot: SlotId::new(slot),
        instance_id: instance_id.map(str::to_owned),
    }
}

/// Before a handshake, nothing is placed.
#[test]
fn test_control_slot_find_before_the_handshake() {
    run(|_| async move {
        let dir = std::env::temp_dir().join(format!("oxia-control-slot-{}", std::process::id()));
        let manifest = Manifest::open(FileFs, &dir).await.unwrap();
        let control = Control::new(2, Some(manifest));
        assert_eq!(
            control.find(1, true, Some("cluster-a")),
            Found::NotInitialized
        );
        assert!(control.routes.borrow().get(1).is_none());

        // The instance of the `MANIFEST` counts as the handshake
        let mut manifest = Manifest::open(FileFs, &dir).await.unwrap();
        manifest.set_instance_id("cluster-a").await.unwrap();
        let control = Control::new(2, Some(manifest));
        let bound = Some("cluster-a");
        let none = Found::None {
            instance_id: bound.map(str::to_owned),
        };
        assert_eq!(control.find(1, false, None), none);
        for other in [None, Some("cluster-b")] {
            assert_eq!(control.find(1, true, other), none);
        }
        assert_eq!(control.find(1, true, bound), on(0, bound));
        assert_eq!(control.find(2, true, bound), on(1, bound));
        // Any call finds it from then on
        assert_eq!(control.find(1, false, None), on(0, bound));

        // The server closes: it places no more shards
        control.status.set(SlotStatus::Closing);
        assert_eq!(control.find(3, true, bound), none);
        assert_eq!(control.find(2, true, bound), on(1, bound));
        assert!(format!("{control:?}").starts_with("ControlSlot { status: Closing"));
        std::fs::remove_dir_all(&dir).unwrap();
    });
}

#[test]
fn test_control_slot_find_in_a_standalone_server() {
    let control = Control::new(1, None);
    assert_eq!(control.find(0, true, None), on(0, None));
    assert_eq!(control.instance_id(), None);
}
