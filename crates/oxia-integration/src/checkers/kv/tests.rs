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

use crate::checkers::history::{ClientId, Outcome, Refusal, Request, SessionId, ShardId};
use crate::checkers::tests::fixtures::{
    Scenario, delete, delete_range, found, get, not_found, put, put_acked, put_request, version,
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

#[test]
fn test_check_passes_the_last_acknowledged_put() {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "1"), put_acked("a", 1, 0));
    scenario.op(30, 40, put("a", "2"), put_acked("a", 2, 1));
    scenario.op(2_000_000, 2_000_010, get("a"), found("a", "2", 2, 1));
    assert_passes(&scenario);
}

#[test]
fn test_check_passes_a_put_and_its_retry_applied_together() {
    // oxia#2203: the timed-out attempt and its retry share a batch, so the
    // acknowledged version of a new key has one modification
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "attempt-1"), Outcome::Unknown);
    scenario.op(21, 30, put("a", "attempt-2"), put_acked("a", 36_048, 1));
    scenario.op(
        2_000_000,
        2_000_010,
        get("a"),
        found("a", "attempt-2", 36_048, 1),
    );
    assert_passes(&scenario);
}

#[test]
fn test_check_passes_a_retry_whose_failed_attempt_never_applied() {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "attempt-1"), Outcome::Unknown);
    scenario.op(21, 30, put("a", "attempt-2"), put_acked("a", 7, 0));
    scenario.op(
        2_000_000,
        2_000_010,
        get("a"),
        found("a", "attempt-2", 7, 0),
    );
    assert_passes(&scenario);
}

#[test]
fn test_check_passes_a_failed_attempt_applied_after_its_retry() {
    // The Java checkers assume a failed attempt lands before its retry or
    // never; nothing in the server orders it so
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "attempt-1"), Outcome::Unknown);
    scenario.op(21, 30, put("a", "attempt-2"), put_acked("a", 5, 0));
    scenario.op(
        2_000_000,
        2_000_010,
        get("a"),
        found("a", "attempt-1", 6, 1),
    );
    assert_passes(&scenario);
}

#[test]
fn test_check_passes_a_get_concurrent_with_a_put() {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "1"), put_acked("a", 1, 0));
    scenario.op(30, 50, put("a", "2"), put_acked("a", 2, 1));
    scenario.op(35, 40, get("a"), found("a", "1", 1, 0));
    scenario.op(36, 41, get("a"), found("a", "2", 2, 1));
    assert_passes(&scenario);
}

#[test]
fn test_check_passes_deletes_and_delete_ranges() {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("/a/1", "1"), put_acked("/a/1", 1, 0));
    scenario.op(10, 20, put("/a/2", "2"), put_acked("/a/2", 2, 0));
    scenario.op(
        30,
        40,
        delete("/a/1"),
        crate::checkers::tests::fixtures::done(),
    );
    scenario.op(50, 60, delete("/a/1"), not_found());
    scenario.op(
        70,
        80,
        delete_range("/a/", "/a/~"),
        crate::checkers::tests::fixtures::done(),
    );
    scenario.op(90, 95, put("/a/1", "3"), put_acked("/a/1", 4, 0));
    scenario.op(2_000_000, 2_000_010, get("/a/1"), found("/a/1", "3", 4, 0));
    scenario.op(2_000_000, 2_000_010, get("/a/2"), not_found());
    assert_passes(&scenario);
}

#[test]
fn test_check_passes_either_outcome_of_an_unknown_delete() {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "1"), put_acked("a", 1, 0));
    scenario.op(30, 40, delete("a"), Outcome::Unknown);
    scenario.op(50, 60, get("a"), found("a", "1", 1, 0));
    scenario.op(2_000_000, 2_000_010, get("a"), not_found());
    assert_passes(&scenario);
}

#[test]
fn test_check_passes_an_ephemeral_record_that_its_session_removed() {
    let mut scenario = Scenario::new();
    let mut ephemeral = put_request("a", "1");
    ephemeral.session = Some(SessionId(9));
    let mut acked = version(1, 0);
    acked.session_id = Some(SessionId(9));
    acked.client_identity = Some("owner".to_owned());
    scenario.op(
        10,
        20,
        Request::Put(ephemeral),
        Outcome::Acked(Response::Put {
            key: "a".to_owned(),
            version: acked,
        }),
    );
    scenario.op(2_000_000, 2_000_010, get("a"), not_found());
    assert_passes(&scenario);
}

#[test]
fn test_check_passes_a_get_of_a_key_nobody_wrote() {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, get("a"), not_found());
    assert_passes(&scenario);
}

#[test]
fn test_check_fails_a_lost_acknowledged_put() {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "1"), put_acked("a", 1, 0));
    scenario.op(2_000_000, 2_000_010, get("a"), not_found());
    assert_fails(&scenario, "absent while an acknowledged put is current");
}

#[test]
fn test_check_fails_a_visible_refused_put() {
    let mut scenario = Scenario::new();
    scenario.op(
        10,
        20,
        put("a", "1"),
        Outcome::Refused(Refusal::UnexpectedVersionId),
    );
    scenario.op(30, 40, get("a"), found("a", "1", 1, 0));
    assert_fails(&scenario, "the refused put of \"1\" is visible");
}

#[test]
fn test_check_fails_a_stale_read() {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "1"), put_acked("a", 1, 0));
    scenario.op(30, 40, put("a", "2"), put_acked("a", 2, 1));
    scenario.op(50, 60, get("a"), found("a", "1", 1, 0));
    assert_fails(&scenario, "can't be current");
}

#[test]
fn test_check_fails_a_put_applied_twice() {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "1"), put_acked("a", 1, 0));
    scenario.op(2_000_000, 2_000_010, get("a"), found("a", "1", 1, 1));
    assert_fails(&scenario, "acknowledged with");
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "1"), Outcome::Unknown);
    scenario.op(2_000_000, 2_000_010, get("a"), found("a", "1", 1, 1));
    assert_fails(
        &scenario,
        "says 2 puts made the record, of 1 that must and 1 that may",
    );
}

#[test]
fn test_check_fails_an_acknowledged_count_that_skips_a_put() {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "1"), put_acked("a", 1, 0));
    scenario.op(30, 40, put("a", "2"), put_acked("a", 2, 0));
    assert_fails(&scenario, "says 1 puts made the record, of 2 that must");
}

#[test]
fn test_check_fails_an_unknown_put_below_an_acknowledged_version() {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "1"), put_acked("a", 5, 0));
    scenario.op(30, 40, put("a", "2"), Outcome::Unknown);
    scenario.op(2_000_000, 2_000_010, get("a"), found("a", "2", 3, 1));
    assert_fails(&scenario, "is not after the acknowledged version 5");
}

#[test]
fn test_check_fails_a_reused_version_id() {
    let mut scenario = Scenario::new();
    let shard = Some(ShardId(3));
    scenario.op_of(
        ClientId(1),
        shard,
        10,
        20,
        put("a", "1"),
        put_acked("a", 4, 0),
    );
    scenario.op_of(
        ClientId(2),
        shard,
        10,
        20,
        put("b", "1"),
        put_acked("b", 4, 0),
    );
    assert_fails(&scenario, "two puts of shard 3 have the version id 4");
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "1"), Outcome::Unknown);
    scenario.op(10, 20, put("a", "2"), Outcome::Unknown);
    scenario.op(100, 110, get("a"), found("a", "1", 4, 0));
    scenario.op(200, 210, get("a"), found("a", "2", 4, 0));
    assert_fails(&scenario, "two puts have the version id 4");
}

#[test]
fn test_check_fails_a_version_that_goes_back() {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "1"), put_acked("a", 9, 0));
    scenario.op(
        30,
        40,
        delete("a"),
        crate::checkers::tests::fixtures::done(),
    );
    scenario.op(50, 60, put("a", "2"), put_acked("a", 8, 0));
    assert_fails(&scenario, "version id 8 is not after 9");
}

#[test]
fn test_check_fails_deletes_that_contradict_the_puts() {
    let mut scenario = Scenario::new();
    scenario.op(
        10,
        20,
        delete("a"),
        crate::checkers::tests::fixtures::done(),
    );
    assert_fails(&scenario, "found a record while the key was absent");
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "1"), put_acked("a", 1, 0));
    scenario.op(30, 40, delete("a"), not_found());
    assert_fails(
        &scenario,
        "found nothing while an acknowledged put was current",
    );
}

#[test]
fn test_check_fails_a_value_nobody_wrote() {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "1"), put_acked("a", 1, 0));
    scenario.op(30, 40, get("a"), found("a", "x", 1, 0));
    assert_fails(&scenario, "\"x\" is the value of no put");
    let mut scenario = Scenario::new();
    scenario.op(30, 40, get("b"), found("b", "x", 1, 0));
    assert_fails(&scenario, "\"x\" is the value of no put");
    let mut scenario = Scenario::new();
    scenario.op(30, 40, get("b"), found("c", "x", 1, 0));
    assert_fails(&scenario, "returned the record of \"c\"");
}

#[test]
fn test_check_fails_wrong_metadata() {
    let mut scenario = Scenario::new();
    let mut new_record = version(1, 0);
    new_record.modified_timestamp = 5;
    scenario.op(
        10,
        20,
        put("a", "1"),
        Outcome::Acked(Response::Put {
            key: "a".to_owned(),
            version: new_record,
        }),
    );
    assert_fails(&scenario, "is new, but its timestamps differ");
    let mut scenario = Scenario::new();
    let mut backwards = version(1, 0);
    backwards.created_timestamp = 5;
    scenario.op(
        10,
        20,
        put("a", "1"),
        Outcome::Acked(Response::Put {
            key: "a".to_owned(),
            version: backwards,
        }),
    );
    assert_fails(&scenario, "modified before it was created");
    let mut scenario = Scenario::new();
    let mut with_session = version(1, 0);
    with_session.session_id = Some(SessionId(1));
    scenario.op(
        10,
        20,
        put("a", "1"),
        Outcome::Acked(Response::Put {
            key: "a".to_owned(),
            version: with_session,
        }),
    );
    assert_fails(&scenario, "has the session Some(SessionId(1))");
    let mut scenario = Scenario::new();
    let mut with_identity = version(1, 0);
    with_identity.client_identity = Some("x".to_owned());
    scenario.op(
        10,
        20,
        put("a", "1"),
        Outcome::Acked(Response::Put {
            key: "a".to_owned(),
            version: with_identity,
        }),
    );
    assert_fails(&scenario, "has a client identity");
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "1"), put_acked("b", 1, 0));
    assert_fails(&scenario, "returned the key \"b\"");
}

#[test]
fn test_check_fails_two_puts_of_one_value() {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "1"), put_acked("a", 1, 0));
    scenario.op(30, 40, put("a", "1"), put_acked("a", 2, 1));
    assert_fails(&scenario, "can't tell them apart");
}

#[test]
fn test_check_passes_a_delete_of_a_key_a_sequence_assigned() {
    let mut scenario = Scenario::new();
    let mut sequence = put_request("/seq", "1");
    sequence.sequence_deltas = vec![1];
    scenario.op(10, 20, Request::Put(sequence), Outcome::Unknown);
    scenario.op(
        30,
        40,
        delete("/seq-00000000000000000001"),
        crate::checkers::tests::fixtures::done(),
    );
    scenario.op(50, 60, get("/seq-00000000000000000001"), not_found());
    assert_passes(&scenario);
}
