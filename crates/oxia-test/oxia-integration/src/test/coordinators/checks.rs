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

use buffa::MessageField;
use oxia_proto::io::oxia::proto::v1::{
    DataServerState, DataServerStatus, NamespaceStatus, SplitMetadata, SplitPhase,
};

use super::*;

fn call(leadership: usize, method: Method, data_server: &str, shard: i64, term: i64) -> Call {
    Call {
        coordinator: 0,
        leadership,
        method,
        data_server: data_server.to_owned(),
        shard,
        term,
    }
}

#[test]
fn test_check_calls_finds_a_term_of_two_leaderships_or_leaders() {
    let first = [
        call(1, Method::NewTerm, "a", 0, 1),
        call(1, Method::NewTerm, "b", 0, 1),
        call(1, Method::BecomeLeader, "a", 0, 1),
        call(2, Method::DeleteShard, "a", 0, 1),
        call(2, Method::NewTerm, "a", 0, 2),
        call(2, Method::NewTerm, "a", 1, 1),
    ];
    let none = BTreeSet::new();
    assert_eq!(check_calls(&first, &none), Vec::<String>::new());

    let of_two = [&first[..], &[call(2, Method::NewTerm, "a", 0, 1)]].concat();
    let failures = check_calls(&of_two, &none);
    assert_eq!(failures.len(), 1, "{failures:?}");
    assert!(failures[0].contains("the term is of the leadership 1"));
    let last_terms = [(0, 1)].into();
    let fenced = [
        call(1, Method::NewTerm, "a", 0, 1),
        call(2, Method::NewTerm, "a", 0, 1),
    ];
    assert_eq!(check_calls(&fenced, &last_terms), Vec::<String>::new());
    let failures = check_calls(&first, &last_terms);
    assert_eq!(failures.len(), 1, "{failures:?}");
    assert!(failures[0].contains("the shard is split"));

    let two_leaders = [&first[..], &[call(1, Method::BecomeLeader, "b", 0, 1)]].concat();
    let failures = check_calls(&two_leaders, &none);
    assert_eq!(failures.len(), 1, "{failures:?}");
    assert!(failures[0].contains("a leads the term"));
}

fn server(name: &str) -> DataServerIdentity {
    DataServerIdentity {
        name: Some(name.to_owned()),
        ..DataServerIdentity::default()
    }
}

fn shard(term: i64, leader: Option<&str>, ensemble: &[&str]) -> ShardMetadata {
    ShardMetadata {
        status: ShardStatus::SteadyState.into(),
        term,
        leader: MessageField::from(leader.map(server)),
        ensemble: ensemble.iter().map(|name| server(name)).collect(),
        ..ShardMetadata::default()
    }
}

/// A status with one shard, 3, and the next id 4.
fn status(shard: Option<ShardMetadata>) -> ClusterStatus {
    let namespace = NamespaceStatus {
        shards: shard.into_iter().map(|shard| (3, shard)).collect(),
        ..NamespaceStatus::default()
    };
    ClusterStatus {
        namespaces: [("default".to_owned(), namespace)].into_iter().collect(),
        shard_id_generator: 4,
        ..ClusterStatus::default()
    }
}

/// The only failure of the change of the status from `old` to `new`.
fn failure(old: ClusterStatus, new: ClusterStatus) -> String {
    let failures = check_statuses(&[old, new]);
    assert_eq!(failures.len(), 1, "{failures:?}");
    failures.into_iter().next().unwrap()
}

#[test]
fn test_check_statuses_takes_what_the_coordinators_do() {
    let mut deleting = shard(3, None, &["a", "b", "d"]);
    deleting.status = ShardStatus::Deleting.into();
    let statuses = [
        status(None),
        status(Some(shard(-1, None, &["a", "b", "c"]))),
        status(Some(shard(0, None, &["a", "b", "c"]))),
        status(Some(shard(0, Some("a"), &["a", "b", "c"]))),
        status(Some(shard(1, None, &["a", "b", "c"]))),
        status(Some(shard(1, Some("b"), &["a", "b", "d"]))),
        status(Some(deleting)),
        status(None),
    ];
    assert_eq!(check_statuses(&statuses), Vec::<String>::new());
}

#[test]
fn test_check_statuses_finds_what_goes_wrong_with_a_shard() {
    let members = ["a", "b", "c"];
    let old = || status(Some(shard(2, Some("a"), &members)));
    let back = failure(old(), status(Some(shard(1, None, &members))));
    assert!(
        back.contains("the term of shard 3 changed from 2 to 1"),
        "{back}"
    );
    let leader = failure(old(), status(Some(shard(2, Some("b"), &members))));
    assert!(
        leader.contains("the leader of term 2 of shard 3"),
        "{leader}"
    );
    let lost = failure(old(), status(Some(shard(3, None, &["a", "d", "e"]))));
    assert!(lost.contains("more than one member of shard 3"), "{lost}");
    let gone = failure(old(), status(None));
    assert!(gone.contains("shard 3 is gone"), "{gone}");

    let mut deleting = shard(2, None, &members);
    deleting.status = ShardStatus::Deleting.into();
    let restored = failure(status(Some(deleting.clone())), old());
    assert!(restored.contains("shard 3 was being deleted"), "{restored}");
    let failures = check_statuses(&[status(Some(deleting)), status(None), old()]);
    assert_eq!(failures, ["status 2: shard 3 is back, and was deleted"]);
}

#[test]
fn test_check_statuses_finds_what_goes_wrong_with_the_cluster() {
    let mut early = status(Some(shard(-1, None, &["a"])));
    early.shard_id_generator = 3;
    let not_given = failure(
        ClusterStatus {
            shard_id_generator: 3,
            ..status(None)
        },
        early,
    );
    assert!(
        not_given.contains("shard 3 has an id that isn't given yet"),
        "{not_given}"
    );
    let generator = failure(
        status(None),
        ClusterStatus {
            shard_id_generator: 3,
            ..status(None)
        },
    );
    assert!(
        generator.contains("the next shard id changed from 4 to 3"),
        "{generator}"
    );
    let other = ClusterStatus {
        instance_id: "other".to_owned(),
        ..status(None)
    };
    let instance = failure(status(None), other);
    assert!(instance.contains("the instance id"), "{instance}");

    let with_state = |state: DataServerState| {
        let data_server = DataServerStatus {
            state: state.into(),
            ..DataServerStatus::default()
        };
        ClusterStatus {
            data_servers: [("a".to_owned(), data_server)].into_iter().collect(),
            ..status(None)
        }
    };
    let draining = with_state(DataServerState::DATA_SERVER_STATE_DRAINING);
    let drained = with_state(DataServerState::DATA_SERVER_STATE_DRAINED);
    let forward = check_statuses(&[draining.clone(), drained.clone()]);
    assert_eq!(forward, Vec::<String>::new());
    // A data server that drains can come back, and one that is drained can't
    let running = with_state(DataServerState::DATA_SERVER_STATE_RUNNING);
    let back = check_statuses(&[draining.clone(), running.clone()]);
    assert_eq!(back, Vec::<String>::new());
    for state in [draining, running] {
        let state = failure(drained.clone(), state);
        assert!(state.contains("the state of a"), "{state}");
    }
}

/// A data server is drained once each shard that had it has caught up without it. That the shard elects again since, or
/// is deleted, changes nothing.
#[test]
fn test_check_statuses_finds_a_data_server_that_is_drained_too_early() {
    let with_state = |shard: ShardMetadata, state: DataServerState| {
        let data_server = DataServerStatus {
            state: state.into(),
            ..DataServerStatus::default()
        };
        ClusterStatus {
            data_servers: [("a".to_owned(), data_server)].into_iter().collect(),
            ..status(Some(shard))
        }
    };
    let caught_up = |term, ensemble: &[&str]| ShardMetadata {
        ensemble_caught_up: true,
        ..shard(term, Some("b"), ensemble)
    };
    let draining = DataServerState::DATA_SERVER_STATE_DRAINING;
    let drained = DataServerState::DATA_SERVER_STATE_DRAINED;
    let (old, new) = (["a", "b", "c"], ["b", "c", "d"]);
    let left = [
        with_state(caught_up(1, &old), draining),
        with_state(shard(2, Some("b"), &new), draining),
    ];
    let in_time = [
        with_state(caught_up(2, &new), draining),
        with_state(shard(3, None, &new), drained),
        with_state(shard(3, Some("c"), &new), drained),
        with_state(
            caught_up(3, &new),
            DataServerState::DATA_SERVER_STATE_RUNNING,
        ),
        with_state(caught_up(3, &new), drained),
    ];
    // It can come back only once it is confirmed that it was drained, and gone for a while
    let mut gone = in_time[1].clone();
    gone.data_servers.clear();
    let statuses = [&left[..], &in_time[..3], &[gone], &in_time[3..]].concat();
    assert_eq!(check_statuses(&statuses), Vec::<String>::new());

    let failure = "status 2: a is drained, and shard 3 hasn't caught up without it";
    for early in [shard(2, Some("b"), &new), caught_up(2, &old)] {
        let early = [&left[..], &[with_state(early, drained)]].concat();
        assert_eq!(check_statuses(&early), [failure]);
    }
    let mut deleting = shard(2, None, &old);
    deleting.status = ShardStatus::Deleting.into();
    let deleted = [
        with_state(caught_up(1, &old), draining),
        with_state(deleting, drained),
    ];
    assert_eq!(check_statuses(&deleted), Vec::<String>::new());
}

/// A split, up to its two ends: its child is fenced in the terms of the parent, and the status changes who could
/// lead it.
#[test]
fn test_check_statuses_takes_a_split() {
    let split = |phase: SplitPhase, children: &[i64]| SplitMetadata {
        phase: phase.into(),
        parent_shard_id: 2,
        child_shard_ids: children.to_vec(),
        ..SplitMetadata::default()
    };
    let child = |phase, term, leader| ShardMetadata {
        split: split(phase, &[]).into(),
        ..shard(term, leader, &["a", "b", "c"])
    };
    let started = [
        status(Some(child(SplitPhase::Bootstrap, -1, None))),
        status(Some(child(SplitPhase::CatchUp, 1, Some("a")))),
    ];
    let complete = [
        status(Some(child(SplitPhase::Finalize, 1, Some("b")))),
        status(Some(shard(1, None, &["a", "b", "c"]))),
        status(Some(shard(2, Some("c"), &["a", "b", "c"]))),
    ];
    let mut deleting = shard(1, None, &[]);
    deleting.status = ShardStatus::Deleting.into();
    let given_up = [status(Some(deleting.clone())), status(None)];
    for end in [&complete[..], &given_up] {
        let statuses = [&started[..], end].concat();
        assert_eq!(check_statuses(&statuses), Vec::<String>::new());
        assert_eq!(last_terms(&statuses), BTreeSet::new());
    }

    let mut parent = shard(3, None, &["a", "b", "c"]);
    parent.split = split(SplitPhase::Finalize, &[8, 9]).into();
    let statuses = [status(Some(parent.clone())), status(Some(deleting))];
    assert_eq!(last_terms(&statuses), [(3, 3)].into());
    let old = status(Some(parent));
    let back = failure(old, status(Some(shard(4, Some("a"), &["a", "b", "c"]))));
    assert!(back.contains("shard 3 was split, and is"), "{back}");
}
