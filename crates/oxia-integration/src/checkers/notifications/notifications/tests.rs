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

use crate::checkers::history::{ClientId, Outcome, ShardId};
use crate::checkers::notifications::check;
use crate::checkers::tests::fixtures::{
    Scenario, created, delete, delete_range, deleted, done, found, get, modified, put, put_acked,
    range_deleted,
};

const SHARD: Option<ShardId> = Some(ShardId(0));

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

/// A scenario with one subscription to shard 0, open at the end.
fn subscribed() -> (Scenario, crate::checkers::history::SubscriptionId) {
    let mut scenario = Scenario::new();
    let subscription = scenario.subscribe(1, 0, 0, None);
    (scenario, subscription)
}

fn put_on_shard(scenario: &mut Scenario, at: u64, key: &str, value: &str, outcome: Outcome) {
    scenario.op_of(ClientId(1), SHARD, at, at + 5, put(key, value), outcome);
}

#[test]
fn test_check_passes_a_created_modified_and_deleted_key() {
    let (mut scenario, subscription) = subscribed();
    put_on_shard(&mut scenario, 10, "a", "1", put_acked("a", 1, 0));
    put_on_shard(&mut scenario, 20, "a", "2", put_acked("a", 2, 1));
    scenario.op_of(ClientId(1), SHARD, 30, 35, delete("a"), done());
    scenario.batch(subscription, 1, 16, vec![created("a", 1)]);
    scenario.batch(subscription, 2, 26, vec![modified("a", 2)]);
    scenario.batch(subscription, 3, 36, vec![deleted("a")]);
    assert_passes(&scenario);
}

#[test]
fn test_check_passes_a_new_key_first_notified_as_modified() {
    // oxia#2203: the timed-out attempt and its retry were applied in one
    // batch, which keeps the last operation: KeyModified, at the retry's
    // version, whose modifications_count is 1
    let (mut scenario, subscription) = subscribed();
    put_on_shard(&mut scenario, 10, "a", "attempt-1", Outcome::Unknown);
    put_on_shard(
        &mut scenario,
        16,
        "a",
        "attempt-2",
        put_acked("a", 36_048, 1),
    );
    scenario.batch(subscription, 7, 25, vec![modified("a", 36_048)]);
    assert_passes(&scenario);
}

#[test]
fn test_check_passes_a_put_coalesced_with_a_later_delete() {
    let (mut scenario, subscription) = subscribed();
    put_on_shard(&mut scenario, 10, "a", "1", put_acked("a", 1, 0));
    scenario.op_of(ClientId(1), SHARD, 10, 15, delete("a"), done());
    scenario.batch(subscription, 1, 16, vec![deleted("a")]);
    assert_passes(&scenario);
}

#[test]
fn test_check_passes_a_redelivery_after_a_resubscribe() {
    let mut scenario = Scenario::new();
    let first = scenario.subscribe(1, 0, 0, Some(30));
    let second = scenario.subscribe(2, 0, 30, None);
    put_on_shard(&mut scenario, 10, "a", "1", put_acked("a", 1, 0));
    put_on_shard(&mut scenario, 20, "a", "2", put_acked("a", 2, 1));
    scenario.batch(first, 1, 16, vec![created("a", 1)]);
    scenario.batch(first, 2, 26, vec![modified("a", 2)]);
    scenario.batch(second, 2, 31, vec![modified("a", 2)]);
    assert_passes(&scenario);
}

#[test]
fn test_check_passes_a_range_delete_and_its_replacement() {
    let (mut scenario, subscription) = subscribed();
    put_on_shard(&mut scenario, 10, "/a/1", "1", put_acked("/a/1", 1, 0));
    scenario.op_of(
        ClientId(1),
        SHARD,
        20,
        25,
        delete_range("/a/", "/a/~"),
        done(),
    );
    scenario.op_of(
        ClientId(1),
        SHARD,
        30,
        35,
        delete_range("/b/", "/b/~"),
        done(),
    );
    put_on_shard(&mut scenario, 30, "/b/", "2", put_acked("/b/", 3, 0));
    scenario.batch(subscription, 1, 16, vec![created("/a/1", 1)]);
    scenario.batch(subscription, 2, 26, vec![range_deleted("/a/", "/a/~")]);
    // The put of the range's start key in the same batch replaces its
    // notification
    scenario.batch(subscription, 3, 36, vec![created("/b/", 3)]);
    assert_passes(&scenario);
}

#[test]
fn test_check_passes_unknown_writes_notified_or_not() {
    let (mut scenario, subscription) = subscribed();
    put_on_shard(&mut scenario, 10, "a", "1", Outcome::Unknown);
    put_on_shard(&mut scenario, 10, "b", "1", Outcome::Unknown);
    scenario.batch(subscription, 1, 16, vec![created("a", 4)]);
    assert_passes(&scenario);
}

#[test]
fn test_check_fails_a_type_that_contradicts_the_version() {
    let (mut scenario, subscription) = subscribed();
    put_on_shard(&mut scenario, 10, "a", "attempt-1", Outcome::Unknown);
    put_on_shard(
        &mut scenario,
        16,
        "a",
        "attempt-2",
        put_acked("a", 36_048, 1),
    );
    scenario.batch(subscription, 7, 25, vec![created("a", 36_048)]);
    assert_fails(
        &scenario,
        "Created { version_id: 36048 } for a version with modifications_count 1",
    );
    let (mut scenario, subscription) = subscribed();
    put_on_shard(&mut scenario, 10, "a", "1", Outcome::Unknown);
    scenario.op(20, 25, get("a"), found("a", "1", 3, 0));
    scenario.batch(subscription, 1, 16, vec![modified("a", 3)]);
    assert_fails(
        &scenario,
        "Modified { version_id: 3 } for a version with modifications_count 0",
    );
}

#[test]
fn test_check_fails_a_lost_notification() {
    let (mut scenario, subscription) = subscribed();
    put_on_shard(&mut scenario, 10, "a", "1", put_acked("a", 1, 0));
    put_on_shard(&mut scenario, 20, "a", "2", put_acked("a", 2, 1));
    scenario.batch(subscription, 1, 16, vec![created("a", 1)]);
    assert_fails(&scenario, "the put of version 2 is not notified");
    let (mut scenario, subscription) = subscribed();
    put_on_shard(&mut scenario, 10, "a", "1", put_acked("a", 1, 0));
    scenario.op_of(ClientId(1), SHARD, 30, 35, delete("a"), done());
    scenario.batch(subscription, 1, 16, vec![created("a", 1)]);
    assert_fails(&scenario, "the delete is not notified");
    let (mut scenario, _) = subscribed();
    scenario.op_of(
        ClientId(1),
        SHARD,
        30,
        35,
        delete_range("/a/", "/a/~"),
        done(),
    );
    assert_fails(&scenario, "is not notified");
}

#[test]
fn test_check_skips_completeness_without_an_open_subscription() {
    let mut scenario = Scenario::new();
    scenario.subscribe(1, 0, 0, Some(5));
    put_on_shard(&mut scenario, 10, "a", "1", put_acked("a", 1, 0));
    assert_passes(&scenario);
}

#[test]
fn test_check_fails_offsets_that_go_back() {
    let (mut scenario, subscription) = subscribed();
    put_on_shard(&mut scenario, 10, "a", "1", put_acked("a", 1, 0));
    put_on_shard(&mut scenario, 10, "b", "1", put_acked("b", 2, 0));
    scenario.batch(subscription, 2, 16, vec![created("a", 1)]);
    scenario.batch(subscription, 2, 17, vec![created("b", 2)]);
    assert_fails(&scenario, "offset 2 after offset 2");
}

#[test]
fn test_check_fails_a_key_named_twice_in_a_batch() {
    let (mut scenario, subscription) = subscribed();
    put_on_shard(&mut scenario, 10, "a", "1", Outcome::Unknown);
    put_on_shard(&mut scenario, 10, "a", "2", Outcome::Unknown);
    scenario.batch(subscription, 1, 16, vec![created("a", 1), modified("a", 2)]);
    assert_fails(&scenario, "names the key twice");
}

#[test]
fn test_check_fails_notifications_that_no_write_explains() {
    let (mut scenario, subscription) = subscribed();
    scenario.batch(subscription, 1, 16, vec![created("a", 1)]);
    assert_fails(&scenario, "no write sent before it explains");
    let (mut scenario, subscription) = subscribed();
    put_on_shard(&mut scenario, 10, "a", "1", put_acked("a", 1, 0));
    scenario.batch(subscription, 1, 16, vec![created("a", 1)]);
    scenario.batch(subscription, 2, 20, vec![deleted("a")]);
    assert_fails(&scenario, "Deleted, which no write sent before it explains");
    let (mut scenario, subscription) = subscribed();
    scenario.op_of(
        ClientId(1),
        SHARD,
        30,
        35,
        delete_range("/a/", "/a/~"),
        done(),
    );
    scenario.batch(subscription, 1, 36, vec![range_deleted("/a/", "/b/")]);
    assert_fails(&scenario, "RangeDeleted");
    // A notification before the write was sent
    let (mut scenario, subscription) = subscribed();
    put_on_shard(&mut scenario, 10, "a", "1", put_acked("a", 1, 0));
    scenario.batch(subscription, 1, 5, vec![created("a", 1)]);
    assert_fails(&scenario, "no write sent before it explains");
}

#[test]
fn test_check_fails_versions_that_go_back() {
    let (mut scenario, subscription) = subscribed();
    put_on_shard(&mut scenario, 10, "a", "1", put_acked("a", 2, 0));
    put_on_shard(&mut scenario, 10, "a", "2", Outcome::Unknown);
    scenario.batch(subscription, 1, 16, vec![created("a", 2)]);
    scenario.batch(subscription, 2, 17, vec![modified("a", 1)]);
    assert_fails(&scenario, "version 1 notified after version 2");
}

#[test]
fn test_check_fails_a_redelivery_that_differs() {
    let mut scenario = Scenario::new();
    let first = scenario.subscribe(1, 0, 0, Some(30));
    let second = scenario.subscribe(2, 0, 30, None);
    put_on_shard(&mut scenario, 10, "a", "1", put_acked("a", 1, 0));
    put_on_shard(&mut scenario, 10, "b", "1", Outcome::Unknown);
    scenario.batch(first, 1, 16, vec![created("a", 1)]);
    scenario.batch(second, 1, 31, vec![created("a", 1), created("b", 2)]);
    assert_fails(&scenario, "two different batches at offset 1");
}

#[test]
fn test_check_fails_the_version_of_another_key() {
    let (mut scenario, subscription) = subscribed();
    put_on_shard(&mut scenario, 10, "a", "1", put_acked("a", 1, 0));
    put_on_shard(&mut scenario, 10, "b", "1", Outcome::Unknown);
    scenario.batch(subscription, 1, 16, vec![created("a", 1)]);
    scenario.batch(subscription, 2, 17, vec![created("b", 1)]);
    assert_fails(&scenario, "version 1 is the version of \"a\"");
}
