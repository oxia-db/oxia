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

//! How the shards of a standalone server get to lead: what the ctl slot does, with data slots
//! that only answer, and what a data slot does, on its shards.

use std::cell::RefCell;
use std::task::Poll;

use buffa::Message;
use oxia_async::watch;
use oxia_ctl::{Ctl, SlotAssignments};
use oxia_db::tests::poll_now;
use oxia_error::{ProtocolError, Status};
use oxia_proto::io::oxia::proto::v1::ShardAssignments;
use oxia_proto::replication::KeySortingType;
use oxia_shard::tests::{NAMESPACE, simulate};
use roble::sim::SimFs;

use super::*;

const SHARDS: StandaloneShards = StandaloneShards {
    count: 3,
    key_sorting: KeySortingType::NATURAL,
    notifications_enabled: true,
};

/// Each data slot leads its part of the shards of a standalone server, and only then do they
/// get the assignments. The first failure ends the start.
#[compio::test]
async fn test_ctl_lead_standalone() {
    for failing in [None, Some(1)] {
        let (assignments, mut latest) = watch();
        let ctl = Ctl::<SimFs>::new(2, None, assignments);
        let asked = RefCell::new(Vec::new());
        let mail = async |slot: SlotId, message| {
            let ToData::Lead { shards, reply, .. } = message else {
                panic!("{message:?}")
            };
            let failed = failing.filter(|shard| shards.contains(shard));
            let error = |shard| DataServerError::Lead {
                shard,
                source: Status::aborted("x"),
            };
            reply.send(failed.map(error).map_or(Ok(()), Err)).unwrap();
            asked.borrow_mut().push((slot.index(), shards));
        };
        let led = lead_standalone(&ctl, 2, SHARDS, mail).await;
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
/// drops what it is asked, or once the ctl places no shard any more.
#[compio::test]
async fn test_ctl_lead_standalone_as_the_server_stops() {
    let ctl = || Ctl::<SimFs>::new(2, None, watch().0);
    let stopped = lead_standalone(&ctl(), 2, SHARDS, async |_, _| {}).await;
    let stopped = stopped.unwrap_err();
    assert!(matches!(stopped, DataServerError::Stopped), "{stopped}");

    let closing = ctl();
    closing.close();
    let asks = async |_, message| panic!("no shard is placed: {message:?}");
    let refused = lead_standalone(&closing, 2, SHARDS, asks)
        .await
        .unwrap_err();
    assert!(
        matches!(refused, DataServerError::Ctl(CtlError::Closing)),
        "{refused}"
    );
}

/// Each shard leads in a new term, until one fails: here at the last term.
#[compio::test]
async fn test_data_slot_leads_the_shards_of_a_standalone_server() {
    simulate(async |env| {
        let director = &*env.director;
        let lead = |shards| lead_shards(director, shards, SHARDS);
        let shard = |id| director.get(id, None).unwrap();
        let term_of = async |id| shard(id).get_status().await.unwrap().term;
        lead(vec![1, 2]).await.unwrap();
        let term = term_of(1).await;
        assert_eq!(term_of(2).await, term);
        lead(vec![1]).await.unwrap();
        assert_eq!(term_of(1).await, term + 1);

        let second = shard(2);
        second.new_term(NAMESPACE, i64::MAX, None).await.unwrap();
        let error = lead(vec![1, 2, 3]).await.unwrap_err();
        let DataServerError::Lead { shard, source } = &error else {
            panic!("{error}")
        };
        assert_eq!(*shard, 2);
        let protocol = ProtocolError::from_status(source);
        assert_eq!(protocol, Some(ProtocolError::InvalidTerm));
        let message = error.to_string();
        assert!(message.starts_with("failed to lead shard 2: "), "{message}");
        assert_eq!(term_of(1).await, term + 2);
        director.get(3, None).unwrap_err();
    })
    .await;
}
