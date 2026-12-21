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

use crate::checkers::history::{Comparison, Get, Outcome, Request, Response, SecondaryIndex};
use crate::checkers::tests::fixtures::{
    Scenario, delete, done, found, not_found, put_acked, put_request, record, scan,
};

use super::*;

const INDEX: &str = "color";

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

fn indexed(key: &str, value: &str, secondary_keys: &[&str]) -> Request {
    let mut put = put_request(key, value);
    put.secondary_indexes = secondary_keys
        .iter()
        .map(|secondary_key| SecondaryIndex {
            index: INDEX.to_owned(),
            key: (*secondary_key).to_owned(),
        })
        .collect();
    Request::Put(put)
}

fn get_by_index(secondary_key: &str) -> Request {
    Request::Get(Get {
        key: secondary_key.to_owned(),
        comparison: Comparison::Equal,
        index: Some(INDEX.to_owned()),
        partition_key: None,
    })
}

fn index_scan(min: &str, max: &str) -> crate::checkers::history::Scan {
    let mut scan = scan(min, max);
    scan.index = Some(INDEX.to_owned());
    scan
}

fn listed(keys: &[&str]) -> Outcome {
    Outcome::Acked(Response::Keys(
        keys.iter().map(|key| (*key).to_owned()).collect(),
    ))
}

/// "r1" with the secondary keys "blue" and "green", "r2" with "green".
fn two_records() -> Scenario {
    let mut scenario = Scenario::new();
    scenario.op(
        10,
        20,
        indexed("r1", "1", &["blue", "green", "green"]),
        put_acked("r1", 1, 0),
    );
    scenario.op(
        10,
        20,
        indexed("r2", "2", &["green"]),
        put_acked("r2", 2, 0),
    );
    scenario
}

#[test]
fn test_check_passes_gets_lists_and_scans() {
    let mut scenario = two_records();
    scenario.op(30, 40, get_by_index("green"), found("r2", "2", 2, 0));
    scenario.op(30, 40, get_by_index("green"), found("r1", "1", 1, 0));
    scenario.op(30, 40, get_by_index("red"), not_found());
    scenario.op(
        30,
        40,
        Request::List(index_scan("blue", "red")),
        listed(&["r1", "r1", "r2"]),
    );
    scenario.op(
        30,
        40,
        Request::List(index_scan("c", "red")),
        listed(&["r1", "r2"]),
    );
    scenario.op(
        30,
        40,
        Request::RangeScan(index_scan("green", "red")),
        Outcome::Acked(Response::Records(vec![
            record("r1", "1", 1, 0),
            record("r2", "2", 2, 0),
        ])),
    );
    assert_passes(&scenario);
}

#[test]
fn test_check_passes_a_record_whose_keys_change_in_flight() {
    let mut scenario = two_records();
    scenario.op(30, 60, indexed("r2", "3", &["red"]), put_acked("r2", 3, 1));
    scenario.op(
        40,
        50,
        Request::List(index_scan("green", "red")),
        listed(&["r1"]),
    );
    scenario.op(
        40,
        50,
        Request::List(index_scan("green", "red")),
        listed(&["r1", "r2"]),
    );
    scenario.op(70, 80, delete("r1"), done());
    scenario.op(90, 100, get_by_index("blue"), not_found());
    assert_passes(&scenario);
}

#[test]
fn test_check_fails_a_get_of_the_wrong_record() {
    let mut scenario = two_records();
    scenario.op(30, 40, get_by_index("blue"), found("r2", "2", 2, 0));
    assert_fails(
        &scenario,
        "the record of \"r2\" has no matching secondary key",
    );
    let mut scenario = two_records();
    scenario.op(30, 40, get_by_index("green"), found("r2", "9", 2, 0));
    assert_fails(&scenario, "\"9\" is the value of no put");
}

#[test]
fn test_check_fails_a_get_that_misses_a_record() {
    let mut scenario = two_records();
    scenario.op(30, 40, get_by_index("blue"), not_found());
    assert_fails(
        &scenario,
        "color/\"blue\" found nothing while \"r1\" has it",
    );
}

#[test]
fn test_check_fails_lists_with_wrong_counts() {
    let mut scenario = two_records();
    scenario.op(
        30,
        40,
        Request::List(index_scan("blue", "red")),
        listed(&["r1", "r2"]),
    );
    assert_fails(&scenario, "\"r1\" is returned 1 times, not 2");
    let mut scenario = two_records();
    scenario.op(
        30,
        40,
        Request::List(index_scan("blue", "red")),
        listed(&["r1", "r1", "r1", "r2"]),
    );
    assert_fails(&scenario, "\"r1\" is returned 3 times, at most 2");
    let mut scenario = two_records();
    scenario.op(
        30,
        40,
        Request::List(index_scan("blue", "red")),
        listed(&["r1", "r1", "r2", "r9"]),
    );
    assert_fails(&scenario, "\"r9\" is a key no put named");
}

#[test]
fn test_check_fails_a_scan_record_out_of_range() {
    let mut scenario = two_records();
    scenario.op(
        30,
        40,
        Request::RangeScan(index_scan("a", "c")),
        Outcome::Acked(Response::Records(vec![
            record("r1", "1", 1, 0),
            record("r2", "2", 2, 0),
        ])),
    );
    assert_fails(&scenario, "\"r2\" is returned 1 times, at most 0");
    assert_fails(
        &scenario,
        "the record of \"r2\" has no matching secondary key",
    );
}
