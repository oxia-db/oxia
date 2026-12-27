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

//! How the ctl slot has the initial shards lead, with data slots that only answer.

use std::cell::RefCell;
use std::path::Path;
use std::sync::Arc;
use std::task::Poll;

use buffa::Message;
use oxia_async::{Publisher, watch};
use oxia_db::tests::poll_now;
use oxia_error::Status;
use oxia_proto::DEFAULT_NAMESPACE;
use oxia_proto::io::oxia::proto::v1::ShardAssignments;

use super::*;
use crate::assignments::{Assignments, SlotAssignments};
use crate::tests::fixtures::{SHARDS, Start, TestCtl, new_ctl_slot};

/// The ctl slot of two data slots, without its thread.
async fn new_ctl(assignments: Publisher<Arc<Assignments>>) -> TestCtl {
    let ctl = new_ctl_slot(
        Start::InitialShards,
        Path::new(""),
        Default::default(),
        assignments,
    );
    ctl.await.unwrap()
}

/// Each data slot leads its part of the initial shards, and only then do they
/// get the assignments. The first failure ends the start.
#[compio::test]
async fn test_ctl_lead_initial_shards() {
    for failing in [None, Some(1)] {
        let (assignments, mut latest) = watch();
        let ctl = new_ctl(assignments).await;
        let asked = RefCell::new(Vec::new());
        let mail = async |slot: SlotId, message| {
            let ToData::Lead(data::Lead { shards, reply, .. }) = message else {
                panic!("{message:?}")
            };
            let failed = failing.filter(|shard| shards.contains(shard));
            let error = |shard| SlotError::LeadershipFailed {
                shard,
                source: Status::aborted("x"),
            };
            reply.send(failed.map(error).map_or(Ok(()), Err)).unwrap();
            asked.borrow_mut().push((slot.index(), shards));
        };
        let led = lead_initial_shards(&ctl, SHARDS, mail).await;
        assert_eq!(asked.take(), [(0, vec![0, 2]), (1, vec![1])]);
        let given = poll_now(latest.next());
        match failing {
            None => {
                led.unwrap();
                let Poll::Ready(assignments) = given else {
                    panic!("no assignments")
                };
                let slot_assignments = SlotAssignments::new();
                slot_assignments.update(assignments);
                let leader = || Ok(b"a:1".to_vec());
                let updates = slot_assignments.register_for_updates(b"", leader);
                let Poll::Ready(Some(answer)) = poll_now(updates.unwrap().next()) else {
                    panic!("no answer")
                };
                let answer = ShardAssignments::decode_from_slice(&answer).unwrap();
                let namespace = &answer.namespaces[DEFAULT_NAMESPACE];
                let shards: Vec<_> = namespace.assignments.iter().map(|s| s.shard).collect();
                assert_eq!(shards, [0, 1, 2]);
            }
            Some(shard) => {
                let error = led.unwrap_err().to_string();
                assert!(error.starts_with(&format!("failed to lead shard {shard}: ")));
                assert!(given.is_pending());
            }
        }
    }
}

/// The start of a server that stops meanwhile ends too: with a data slot that has stopped, which
/// drops what it is asked, or once the server closes.
#[compio::test]
async fn test_ctl_lead_initial_shards_as_the_server_stops() {
    let ctl = new_ctl(watch().0).await;
    let stopped = lead_initial_shards(&ctl, SHARDS, async |_, _| {}).await;
    let stopped = stopped.unwrap_err();
    assert!(matches!(stopped, SlotError::SlotStopped), "{stopped}");

    ctl.tasks().ctx().cancel();
    let asks = async |_, message| panic!("no shard is placed: {message:?}");
    let refused = lead_initial_shards(&ctl, SHARDS, asks).await.unwrap_err();
    assert!(matches!(refused, SlotError::ServerClosing), "{refused}");
}
