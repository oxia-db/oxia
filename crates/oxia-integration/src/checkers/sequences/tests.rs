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

use crate::checkers::history::{Outcome, Request, Response, SequenceUpdate, SubscriptionId, Time};
use crate::checkers::tests::fixtures::{
    Scenario, found, get, put_acked, put_request, unexpected_version,
};

use super::*;

const PREFIX: &str = "/seq";

fn messages(scenario: &Scenario) -> Vec<String> {
    check(scenario.history())
        .iter()
        .map(ToString::to_string)
        .collect()
}

fn assert_passes(scenario: &Scenario) {
    let violations = messages(scenario);
    assert!(violations.is_empty(), "{violations:#?}");
}

fn assert_fails(scenario: &Scenario, expected: &str) {
    let violations = messages(scenario);
    assert!(
        violations
            .iter()
            .any(|violation| violation.contains(expected)),
        "no violation with {expected:?} in {violations:#?}"
    );
}

fn key(values: &[u64]) -> String {
    let parts: Vec<String> = values.iter().map(|value| format!("-{value:020}")).collect();
    format!("{PREFIX}{}", parts.concat())
}

fn append(value: &str, deltas: &[u64]) -> Request {
    let mut put = put_request(PREFIX, value);
    put.partition_key = Some("p".to_owned());
    put.sequence_deltas = deltas.to_vec();
    Request::Put(put)
}

fn assigned(values: &[u64], version_id: i64) -> Outcome {
    put_acked(&key(values), version_id, 0)
}

fn update(scenario: &mut Scenario, values: &[u64], received: u64) {
    scenario
        .history_mut()
        .sequence_updates
        .push(SequenceUpdate {
            subscription: SubscriptionId(1),
            prefix: PREFIX.to_owned(),
            partition_key: "p".to_owned(),
            key: key(values),
            received: Time::from_millis(received),
        });
}

#[test]
fn test_check_passes_concurrent_appends() {
    let mut scenario = Scenario::new();
    scenario.op(10, 50, append("a", &[1]), assigned(&[2], 2));
    scenario.op(10, 50, append("b", &[1]), assigned(&[3], 3));
    scenario.op(10, 50, append("c", &[1]), assigned(&[1], 1));
    scenario.op(60, 70, append("d", &[1]), assigned(&[4], 4));
    assert_passes(&scenario);
}

#[test]
fn test_check_passes_unknown_appends_below_and_above() {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, append("a", &[1]), Outcome::Unknown);
    scenario.op(30, 40, append("b", &[1]), assigned(&[2], 2));
    scenario.op(50, 60, append("c", &[1]), Outcome::Unknown);
    scenario.op(
        2_000_000,
        2_000_010,
        get(&key(&[3])),
        found(&key(&[3]), "c", 3, 0),
    );
    scenario.op(
        2_000_000,
        2_000_010,
        get(&key(&[1])),
        found(&key(&[1]), "a", 1, 0),
    );
    assert_passes(&scenario);
}

#[test]
fn test_check_passes_two_part_deltas() {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, append("a", &[1, 10]), assigned(&[1, 10], 1));
    scenario.op(30, 40, append("b", &[1, 10]), assigned(&[2, 20], 2));
    assert_passes(&scenario);
}

#[test]
fn test_check_passes_updates_that_reach_the_tail() {
    let mut scenario = Scenario::new();
    scenario.subscribe(1, 0, 0, None);
    scenario.op(10, 20, append("a", &[1]), assigned(&[1], 1));
    scenario.op(30, 40, append("b", &[1]), assigned(&[2], 2));
    update(&mut scenario, &[1], 25);
    update(&mut scenario, &[1], 26);
    update(&mut scenario, &[2], 45);
    assert_passes(&scenario);
}

#[test]
fn test_check_fails_keys_that_no_order_explains() {
    let mut scenario = Scenario::new();
    scenario.op(10, 50, append("a", &[1]), assigned(&[1], 1));
    scenario.op(10, 50, append("b", &[1]), assigned(&[1], 2));
    assert_fails(&scenario, "two puts got the key [1]");
    let mut scenario = Scenario::new();
    scenario.op(10, 20, append("a", &[1]), assigned(&[1], 1));
    scenario.op(30, 40, append("b", &[1]), assigned(&[3], 3));
    assert_fails(&scenario, "part 0 of [3] is outside [2, 2]");
    assert_fails(
        &scenario,
        "1 positions below 3 are free, but only 0 puts are unknown",
    );
    let mut scenario = Scenario::new();
    scenario.op(10, 20, append("a", &[1]), assigned(&[2], 1));
    scenario.op(30, 40, append("b", &[1]), assigned(&[1], 3));
    assert_fails(&scenario, "[1] is not after [2], acknowledged before");
    let mut scenario = Scenario::new();
    scenario.op(10, 20, append("a", &[2, 3]), assigned(&[2, 4], 1));
    assert_fails(&scenario, "no multiple of the deltas");
    let mut scenario = Scenario::new();
    scenario.op(10, 20, append("a", &[1]), put_acked("/seq-1", 1, 0));
    assert_fails(&scenario, "\"/seq-1\" is no key of the sequence");
}

#[test]
fn test_check_fails_reads_of_wrong_records() {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, append("a", &[1]), unexpected_version());
    scenario.op(30, 40, get(&key(&[1])), found(&key(&[1]), "a", 1, 0));
    assert_fails(&scenario, "the refused put of");
    let mut scenario = Scenario::new();
    scenario.op(10, 20, append("a", &[1]), assigned(&[1], 1));
    scenario.op(30, 40, get(&key(&[2])), found(&key(&[2]), "a", 1, 0));
    assert_fails(&scenario, "is read at");
    let mut scenario = Scenario::new();
    scenario.op(10, 20, append("a", &[1]), Outcome::Unknown);
    scenario.op(30, 40, get(&key(&[1])), found(&key(&[1]), "a", 1, 0));
    scenario.op(30, 40, get(&key(&[2])), found(&key(&[2]), "a", 2, 0));
    assert_fails(&scenario, "one put is read at");
    let mut scenario = Scenario::new();
    scenario.op(10, 20, append("a", &[1]), Outcome::Unknown);
    scenario.op(
        30,
        40,
        Request::RangeScan(crate::checkers::tests::fixtures::scan(PREFIX, "/seq~")),
        Outcome::Acked(Response::Records(vec![
            crate::checkers::tests::fixtures::record(&key(&[1]), "x", 1, 0),
        ])),
    );
    assert_fails(&scenario, "is the value of no put");
}

#[test]
fn test_check_fails_updates_that_go_back_or_stop() {
    let mut scenario = Scenario::new();
    scenario.subscribe(1, 0, 0, None);
    scenario.op(10, 20, append("a", &[1]), assigned(&[1], 1));
    scenario.op(30, 40, append("b", &[1]), assigned(&[2], 2));
    update(&mut scenario, &[2], 45);
    update(&mut scenario, &[1], 46);
    assert_fails(&scenario, "update [1] after Some([2])");
    let mut scenario = Scenario::new();
    scenario.subscribe(1, 0, 0, None);
    scenario.op(10, 20, append("a", &[1]), assigned(&[1], 1));
    update(&mut scenario, &[5], 45);
    assert_fails(&scenario, "update [5] passes the sum [1] of the deltas");
    let mut scenario = Scenario::new();
    scenario.subscribe(1, 0, 0, None);
    scenario.op(10, 20, append("a", &[1]), assigned(&[1], 1));
    scenario.op(30, 40, append("b", &[1]), assigned(&[2], 2));
    update(&mut scenario, &[1], 25);
    assert_fails(
        &scenario,
        "the last update Some([1]) is before the acknowledged Some([2])",
    );
    let mut scenario = Scenario::new();
    scenario.subscribe(1, 0, 0, None);
    scenario.op(10, 20, append("a", &[1]), assigned(&[1], 1));
    scenario
        .history_mut()
        .sequence_updates
        .push(SequenceUpdate {
            subscription: SubscriptionId(1),
            prefix: PREFIX.to_owned(),
            partition_key: "p".to_owned(),
            key: "/seq-x".to_owned(),
            received: Time::from_millis(30),
        });
    assert_fails(&scenario, "is no key of the sequence");
}

#[test]
fn test_parse_reads_the_parts() {
    assert_eq!(parse(PREFIX, 2, &key(&[1, 20])), Some(vec![1, 20]));
    assert_eq!(parse(PREFIX, 1, &key(&[1, 20])), None);
    assert_eq!(parse(PREFIX, 1, "/seq-1"), None);
    assert_eq!(parse(PREFIX, 1, "/other-00000000000000000001"), None);
    assert_eq!(parse(PREFIX, 1, "/seq00000000000000000001"), None);
}
