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
use grpc_compio::server::SlotContext;
use oxia_dsapi::messages::SlotStatus;
use oxia_proto::io::oxia::proto::v1::KeySorting;

use super::super::ctl::tests::{Start, TestData, ask, on_data_slots};
use super::super::messages::CtlMessage;
use super::*;

fn shards(count: u32) -> StandaloneShards {
    StandaloneShards {
        count,
        key_sorting: KeySortingType::NATURAL,
        notifications_enabled: true,
    }
}

async fn lead(slot_ctx: &SlotContext<TestData>, count: u32) -> Result<(), StandaloneError> {
    let shards = shards(count);
    ask(slot_ctx, |reply| CtlMessage::Lead { shards, reply }).await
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
                let leads = state.director().leader(shard).is_ok();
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
                let leader = state.director().leader(1).unwrap();
                leader.new_term("default", i64::MAX, None).await.unwrap();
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
                assert!(director.leader(0).is_ok());
                assert!(director.leader(1).is_err());
            }
        },
        async |ctl| {
            // The data slots have stopped
            let (reply, led) = oneshot::channel();
            let shards = shards(2);
            let message = CtlMessage::Lead { shards, reply };
            ctl.mailbox().mail(message).await.unwrap();
            let error = led.await.unwrap().unwrap_err();
            assert_eq!(error.to_string(), "a data slot stopped");
        },
    );
}

#[test]
fn test_key_sorting() {
    let cases = [
        (
            EnumValue::from(KeySortingType::NATURAL),
            Some(Encoder::Natural),
        ),
        (
            EnumValue::from(KeySortingType::HIERARCHICAL),
            Some(Encoder::Hierarchical),
        ),
        (EnumValue::from(KeySortingType::UNKNOWN), None),
        (EnumValue::from(7), None),
    ];
    for (key_sorting, expected) in cases {
        assert_eq!(super::key_sorting(key_sorting), expected, "{key_sorting:?}");
    }
}
