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

use crate::checkers::history::{Expected, Outcome, Request};
use crate::checkers::tests::fixtures::{
    Scenario, done, found, get, not_found, put, put_acked, put_request, unexpected_version,
};

use super::*;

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

fn put_if(key: &str, value: &str, expected: Expected) -> Request {
    let mut request = put_request(key, value);
    request.expected = expected;
    Request::Put(request)
}

fn delete_if(key: &str, version_id: i64) -> Request {
    Request::Delete {
        key: key.to_owned(),
        expected: Expected::Version(version_id),
    }
}

#[test]
fn test_check_passes_a_chain_of_conditional_writes() {
    let mut scenario = Scenario::new();
    scenario.op(
        10,
        20,
        put_if("a", "1", Expected::NotExists),
        put_acked("a", 1, 0),
    );
    scenario.op(
        30,
        40,
        put_if("a", "2", Expected::Version(1)),
        put_acked("a", 2, 1),
    );
    scenario.op(
        50,
        60,
        put_if("a", "3", Expected::Version(1)),
        unexpected_version(),
    );
    scenario.op(
        50,
        60,
        put_if("a", "4", Expected::NotExists),
        unexpected_version(),
    );
    scenario.op(70, 80, delete_if("a", 1), unexpected_version());
    scenario.op(90, 100, delete_if("a", 2), done());
    scenario.op(110, 120, delete_if("a", 2), unexpected_version());
    scenario.op(110, 120, delete_if("a", 2), not_found());
    assert_passes(&scenario);
}

#[test]
fn test_check_passes_a_retry_refused_by_its_own_failed_attempt() {
    let mut scenario = Scenario::new();
    scenario.op(
        10,
        20,
        put_if("a", "1", Expected::NotExists),
        put_acked("a", 1, 0),
    );
    scenario.op(
        30,
        40,
        put_if("a", "2", Expected::Version(1)),
        Outcome::Unknown,
    );
    scenario.op(
        41,
        50,
        put_if("a", "3", Expected::Version(1)),
        unexpected_version(),
    );
    scenario.op(60, 70, get("a"), found("a", "2", 2, 1));
    assert_passes(&scenario);
}

#[test]
fn test_check_passes_a_write_on_a_version_no_call_learned() {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "1"), Outcome::Unknown);
    scenario.op(
        30,
        40,
        put_if("a", "2", Expected::Version(5)),
        put_acked("a", 6, 1),
    );
    assert_passes(&scenario);
}

#[test]
fn test_check_fails_a_write_applied_on_a_replaced_version() {
    let mut scenario = Scenario::new();
    scenario.op(
        10,
        20,
        put_if("a", "1", Expected::NotExists),
        put_acked("a", 1, 0),
    );
    scenario.op(
        30,
        40,
        put_if("a", "2", Expected::Version(1)),
        put_acked("a", 2, 1),
    );
    scenario.op(
        50,
        60,
        put_if("a", "3", Expected::Version(1)),
        put_acked("a", 3, 2),
    );
    assert_fails(&scenario, "applied for version 1, which can't be current");
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "1"), put_acked("a", 1, 0));
    scenario.op(30, 40, delete_if("a", 7), done());
    assert_fails(&scenario, "applied for version 7, which can't be current");
}

#[test]
fn test_check_fails_two_writes_that_replace_one_version() {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "1"), put_acked("a", 1, 0));
    scenario.op(
        30,
        40,
        put_if("a", "2", Expected::Version(1)),
        put_acked("a", 2, 1),
    );
    scenario.op(
        30,
        40,
        put_if("a", "3", Expected::Version(1)),
        Outcome::Unknown,
    );
    scenario.op(50, 60, get("a"), found("a", "3", 3, 2));
    assert_fails(&scenario, "two writes replaced version 1");
}

#[test]
fn test_check_fails_a_refusal_at_the_expected_version() {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "1"), put_acked("a", 1, 0));
    scenario.op(
        30,
        40,
        put_if("a", "2", Expected::Version(1)),
        unexpected_version(),
    );
    assert_fails(&scenario, "refused while the record was at version 1");
    let mut scenario = Scenario::new();
    scenario.op(
        10,
        20,
        put_if("a", "1", Expected::NotExists),
        unexpected_version(),
    );
    assert_fails(&scenario, "refused for no record while the key was absent");
}

#[test]
fn test_check_fails_a_create_over_a_record() {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "1"), put_acked("a", 1, 0));
    scenario.op(
        30,
        40,
        put_if("a", "2", Expected::NotExists),
        put_acked("a", 2, 0),
    );
    assert_fails(
        &scenario,
        "a put for no record applied while the key existed",
    );
    let mut scenario = Scenario::new();
    scenario.op(
        10,
        20,
        put_if("a", "1", Expected::NotExists),
        put_acked("a", 1, 1),
    );
    assert_fails(&scenario, "a put for no record made");
}

#[test]
fn test_check_fails_a_wrong_successor() {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "1"), put_acked("a", 4, 0));
    scenario.op(
        30,
        40,
        put_if("a", "2", Expected::Version(4)),
        put_acked("a", 3, 1),
    );
    assert_fails(&scenario, "version 3 replaced version 4");
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "1"), put_acked("a", 4, 0));
    scenario.op(
        30,
        40,
        put_if("a", "2", Expected::Version(4)),
        put_acked("a", 5, 3),
    );
    assert_fails(&scenario, "modifications_count 3 after version 4 with 0");
}
