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

use std::time::Duration;

use crate::checkers::history::{
    ClientId, ClusterEvent, Outcome, Refusal, Request, Response, SessionId, ShardId, Time,
};
use crate::checkers::tests::fixtures::{
    Scenario, done, get, not_found, put_request, record, session_created, version,
};

use super::*;

const OWNER: ClientId = ClientId(7);
const SHARD: ShardId = ShardId(15);
const SESSION: SessionId = SessionId(10_650);
const TIMEOUT: Duration = Duration::from_secs(30);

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

/// A session of `OWNER` on `SHARD`, created in [0, 100] ms, with an
/// ephemeral record "e" put in [500, 600] ms and a keep-alive acknowledged in
/// [1000, 1100] ms.
fn owned_record() -> Scenario {
    let mut scenario = Scenario::new();
    scenario.op_of(
        OWNER,
        Some(SHARD),
        0,
        100,
        Request::CreateSession { timeout: TIMEOUT },
        session_created(SESSION.0),
    );
    let mut ephemeral = put_request("e", "1");
    ephemeral.session = Some(SESSION);
    let mut owned = version(1, 0);
    owned.session_id = Some(SESSION);
    owned.client_identity = Some("owner".to_owned());
    scenario.op_of(
        OWNER,
        Some(SHARD),
        500,
        600,
        Request::Put(ephemeral),
        Outcome::Acked(Response::Put {
            key: "e".to_owned(),
            version: owned,
        }),
    );
    keep_alive(&mut scenario, 1_000, Some(1_100), done());
    scenario
}

fn keep_alive(scenario: &mut Scenario, invoked: u64, completed: Option<u64>, outcome: Outcome) {
    scenario.op_of(
        OWNER,
        Some(SHARD),
        invoked,
        completed,
        Request::KeepAlive { session: SESSION },
        outcome,
    );
}

/// A read of "e" by an observer, which sees the record.
fn read_present(scenario: &mut Scenario, at: u64) {
    let mut seen = record("e", "1", 1, 0);
    seen.version.session_id = Some(SESSION);
    seen.version.client_identity = Some("owner".to_owned());
    scenario.op_of(
        ClientId(2),
        Some(SHARD),
        at,
        at + 10,
        get("e"),
        Outcome::Acked(Response::Record(seen)),
    );
}

fn read_absent(scenario: &mut Scenario, at: u64) {
    scenario.op_of(ClientId(2), Some(SHARD), at, at + 10, get("e"), not_found());
}

fn kill_owner(scenario: &mut Scenario, at: u64) {
    scenario.event(ClusterEvent::ClientKilled {
        client: OWNER,
        time: Time::from_millis(at),
    });
}

fn unavailable(scenario: &mut Scenario, from: u64, to: u64) {
    scenario.event(ClusterEvent::Unavailable {
        shard: SHARD,
        from: Time::from_millis(from),
        to: Time::from_millis(to),
    });
}

fn leader_change(scenario: &mut Scenario, at: u64) {
    scenario.event(ClusterEvent::LeaderChange {
        shard: SHARD,
        term: 14,
        time: Time::from_millis(at),
    });
}

#[test]
fn test_check_passes_a_record_kept_while_alive_and_gone_after_expiry() {
    let mut scenario = owned_record();
    kill_owner(&mut scenario, 2_000);
    read_present(&mut scenario, 20_000);
    read_absent(&mut scenario, 40_000);
    assert_passes(&scenario);
}

#[test]
fn test_check_passes_an_expiry_restarted_by_a_slow_failover() {
    // oxia#2204, run 030: the old leader expired the session one timeout
    // after its last keep-alive, but couldn't commit the delete; the new
    // leader, elected 30 s later, started the timeout again. The record is
    // still there 90.5 s after the crash, past chaos' 2 x timeout + 30 s.
    let mut scenario = owned_record();
    kill_owner(&mut scenario, 2_000);
    unavailable(&mut scenario, 31_100, 61_400);
    leader_change(&mut scenario, 61_400);
    read_present(&mut scenario, 90_500);
    read_absent(&mut scenario, 95_000);
    assert_passes(&scenario);
}

#[test]
fn test_check_passes_an_expiry_delayed_by_an_unavailable_shard() {
    // oxia#2204, run 026: the leader expired the session on time, but the
    // node stalled and the delete committed late
    let mut scenario = owned_record();
    kill_owner(&mut scenario, 2_000);
    unavailable(&mut scenario, 30_000, 150_000);
    read_present(&mut scenario, 149_000);
    assert_passes(&scenario);
}

#[test]
fn test_check_passes_an_unknown_keep_alive_that_arrived_late() {
    let mut scenario = owned_record();
    keep_alive(&mut scenario, 1_900, None, Outcome::Unknown);
    kill_owner(&mut scenario, 2_000);
    // The unknown keep-alive arrived by 2.9 s: the expiry is by 33.9 s
    read_present(&mut scenario, 33_000);
    assert_passes(&scenario);
}

#[test]
fn test_check_passes_a_refused_keep_alive_after_the_timeout() {
    let mut scenario = owned_record();
    keep_alive(
        &mut scenario,
        40_000,
        Some(40_100),
        Outcome::Refused(Refusal::SessionDoesNotExist),
    );
    assert_passes(&scenario);
}

#[test]
fn test_check_passes_a_record_deleted_while_alive() {
    let mut scenario = owned_record();
    scenario.op_of(
        OWNER,
        Some(SHARD),
        2_000,
        2_100,
        crate::checkers::tests::fixtures::delete("e"),
        done(),
    );
    keep_alive(&mut scenario, 5_000, Some(5_100), done());
    read_absent(&mut scenario, 3_000);
    assert_passes(&scenario);
}

#[test]
fn test_check_fails_a_record_that_outlives_its_expiry() {
    let mut scenario = owned_record();
    kill_owner(&mut scenario, 2_000);
    read_present(&mut scenario, 40_000);
    assert_fails(&scenario, "session 10650 expired by 32.100s");
    // A leader change after the expiry committed doesn't restart it
    let mut scenario = owned_record();
    kill_owner(&mut scenario, 2_000);
    leader_change(&mut scenario, 35_000);
    read_present(&mut scenario, 40_000);
    assert_fails(&scenario, "expired by 32.100s");
}

#[test]
fn test_check_fails_a_record_gone_while_its_session_lives() {
    let mut scenario = owned_record();
    read_absent(&mut scenario, 20_000);
    assert_fails(&scenario, "the record is gone while its session is alive");
    // A keep-alive acknowledged later proves it alive too
    let mut scenario = owned_record();
    read_absent(&mut scenario, 40_000);
    keep_alive(&mut scenario, 45_000, Some(45_100), done());
    assert_fails(&scenario, "the record is gone while its session is alive");
}

#[test]
fn test_check_fails_a_record_seen_after_its_close() {
    let mut scenario = owned_record();
    scenario.op_of(
        OWNER,
        Some(SHARD),
        2_000,
        2_100,
        Request::CloseSession { session: SESSION },
        done(),
    );
    read_absent(&mut scenario, 2_200);
    assert_passes(&scenario);
    read_present(&mut scenario, 3_000);
    assert_fails(&scenario, "session 10650 was closed at 2.100s");
}

#[test]
fn test_check_fails_a_live_session_refused() {
    let mut scenario = owned_record();
    keep_alive(
        &mut scenario,
        10_000,
        Some(10_100),
        Outcome::Refused(Refusal::SessionDoesNotExist),
    );
    assert_fails(&scenario, "session 10650 refused while operation");
    let mut scenario = owned_record();
    let mut ephemeral = put_request("f", "1");
    ephemeral.session = Some(SESSION);
    scenario.op_of(
        OWNER,
        Some(SHARD),
        10_000,
        10_100,
        Request::Put(ephemeral),
        Outcome::Refused(Refusal::SessionDoesNotExist),
    );
    assert_fails(&scenario, "refused for a session that operation");
}

#[test]
fn test_check_fails_a_put_on_a_session_never_created() {
    let mut scenario = Scenario::new();
    let mut ephemeral = put_request("e", "1");
    ephemeral.session = Some(SessionId(99));
    scenario.op(
        10,
        20,
        Request::Put(ephemeral),
        crate::checkers::tests::fixtures::put_acked("e", 1, 0),
    );
    assert_fails(&scenario, "never created");
}
