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

use crate::checkers::history::{Comparison, Get, Outcome, Request, Response};
use crate::checkers::tests::fixtures::{
    Scenario, delete, done, found, get_compared, not_found, put, put_acked, put_request, record,
    scan, unexpected_version,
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

fn keys(keys: &[&str]) -> Outcome {
    Outcome::Acked(Response::Keys(
        keys.iter().map(|key| (*key).to_owned()).collect(),
    ))
}

fn list(min: &str, max: &str) -> Request {
    Request::List(scan(min, max))
}

/// "/b", "/ab/x" and "/a/b", in Oxia's order, which bytewise is the reverse.
fn three_levels() -> Scenario {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("/b", "1"), put_acked("/b", 1, 0));
    scenario.op(10, 20, put("/ab/x", "2"), put_acked("/ab/x", 2, 0));
    scenario.op(10, 20, put("/a/b", "3"), put_acked("/a/b", 3, 0));
    scenario
}

#[test]
fn test_check_passes_a_list_in_oxia_order() {
    let mut scenario = three_levels();
    scenario.op(30, 40, list("/a", "/z/z"), keys(&["/b", "/ab/x", "/a/b"]));
    // The range of the children of "/a" holds "/a/b" only: "/ab/x" sorts
    // before "/a/"
    scenario.op(30, 40, list("/a/", "/a/~"), keys(&["/a/b"]));
    assert_passes(&scenario);
}

#[test]
fn test_check_passes_a_key_in_flight_either_way() {
    let mut scenario = three_levels();
    scenario.op(30, 60, put("/c", "4"), put_acked("/c", 4, 0));
    scenario.op(35, 40, list("/a", "/z"), keys(&["/b"]));
    scenario.op(35, 40, list("/a", "/z"), keys(&["/b", "/c"]));
    scenario.op(35, 40, delete("/b"), Outcome::Unknown);
    scenario.op(50, 55, list("/a", "/z"), keys(&["/c"]));
    assert_passes(&scenario);
}

#[test]
fn test_check_passes_a_range_scan() {
    let mut scenario = three_levels();
    scenario.op(
        30,
        40,
        Request::RangeScan(scan("/a", "/z/z")),
        Outcome::Acked(Response::Records(vec![
            record("/b", "1", 1, 0),
            record("/ab/x", "2", 2, 0),
            record("/a/b", "3", 3, 0),
        ])),
    );
    assert_passes(&scenario);
}

#[test]
fn test_check_passes_the_ordered_gets() {
    let mut scenario = Scenario::new();
    for (key, version_id) in [("a", 1), ("c", 2), ("e", 3)] {
        scenario.op(10, 20, put(key, key), put_acked(key, version_id, 0));
    }
    scenario.op(
        30,
        40,
        get_compared("d", Comparison::Floor),
        found("c", "c", 2, 0),
    );
    scenario.op(
        30,
        40,
        get_compared("c", Comparison::Floor),
        found("c", "c", 2, 0),
    );
    scenario.op(
        30,
        40,
        get_compared("d", Comparison::Ceiling),
        found("e", "e", 3, 0),
    );
    scenario.op(
        30,
        40,
        get_compared("c", Comparison::Lower),
        found("a", "a", 1, 0),
    );
    scenario.op(
        30,
        40,
        get_compared("c", Comparison::Higher),
        found("e", "e", 3, 0),
    );
    scenario.op(30, 40, get_compared("e", Comparison::Higher), not_found());
    scenario.op(30, 40, get_compared("a", Comparison::Lower), not_found());
    assert_passes(&scenario);
}

#[test]
fn test_check_passes_a_partition_that_holds_some_keys() {
    let mut scenario = Scenario::new();
    let mut routed = put_request("a", "1");
    routed.partition_key = Some("p".to_owned());
    scenario.op(10, 20, Request::Put(routed), put_acked("a", 1, 0));
    scenario.op(10, 20, put("b", "2"), put_acked("b", 2, 0));
    let mut partitioned = scan("a", "z");
    partitioned.partition_key = Some("p".to_owned());
    scenario.op(30, 40, Request::List(partitioned.clone()), keys(&["a"]));
    assert_passes(&scenario);
    scenario.op(30, 40, Request::List(partitioned), keys(&["b"]));
    assert_fails(&scenario, "\"a\" is missing while present");
    let mut scenario = Scenario::new();
    let mut routed = put_request("a", "1");
    routed.partition_key = Some("p".to_owned());
    scenario.op(10, 20, Request::Put(routed), put_acked("a", 1, 0));
    scenario.op(
        30,
        40,
        Request::Get(Get {
            key: "b".to_owned(),
            comparison: Comparison::Floor,
            index: None,
            partition_key: Some("q".to_owned()),
        }),
        not_found(),
    );
    assert_passes(&scenario);
}

#[test]
fn test_check_fails_a_bytewise_order() {
    let mut scenario = three_levels();
    scenario.op(30, 40, list("/a", "/z/z"), keys(&["/a/b", "/ab/x", "/b"]));
    assert_fails(&scenario, "\"/ab/x\" comes before \"/b\"");
}

#[test]
fn test_check_fails_a_list_that_misses_or_adds_keys() {
    let mut scenario = three_levels();
    scenario.op(30, 40, list("/a", "/z/z"), keys(&["/b", "/a/b"]));
    assert_fails(&scenario, "\"/ab/x\" is missing while present");
    let mut scenario = three_levels();
    scenario.op(30, 40, delete("/b"), done());
    scenario.op(50, 60, list("/a", "/z/z"), keys(&["/b", "/ab/x", "/a/b"]));
    assert_fails(&scenario, "\"/b\" is listed while absent");
    let mut scenario = three_levels();
    scenario.op(
        30,
        40,
        list("/a", "/z/z"),
        keys(&["/b", "/c", "/ab/x", "/a/b"]),
    );
    assert_fails(&scenario, "\"/c\" is a key no put named");
    let mut scenario = three_levels();
    scenario.op(30, 40, list("/a/", "/a/~"), keys(&["/b", "/a/b"]));
    assert_fails(&scenario, "\"/b\" is outside");
}

#[test]
fn test_check_fails_a_range_scan_with_a_wrong_record() {
    let mut scenario = three_levels();
    scenario.op(10, 20, put("/a/b", "4"), unexpected_version());
    scenario.op(
        30,
        40,
        Request::RangeScan(scan("/a/", "/a/~")),
        Outcome::Acked(Response::Records(vec![record("/a/b", "4", 3, 0)])),
    );
    assert_fails(&scenario, "the refused put of \"4\" is visible");
}

#[test]
fn test_check_fails_ordered_gets_that_skip_or_cross() {
    let mut scenario = Scenario::new();
    for (key, version_id) in [("a", 1), ("c", 2), ("e", 3)] {
        scenario.op(10, 20, put(key, key), put_acked(key, version_id, 0));
    }
    scenario.op(
        30,
        40,
        get_compared("d", Comparison::Floor),
        found("a", "a", 1, 0),
    );
    assert_fails(&scenario, "Floor of \"d\" skipped \"c\", which is present");
    scenario.op(
        30,
        40,
        get_compared("d", Comparison::Ceiling),
        found("c", "c", 2, 0),
    );
    assert_fails(&scenario, "Ceiling of \"d\" returned \"c\"");
    scenario.op(30, 40, get_compared("c", Comparison::Higher), not_found());
    assert_fails(&scenario, "Higher of \"c\" skipped \"e\", which is present");
    scenario.op(
        30,
        40,
        get_compared("c", Comparison::Lower),
        found("c", "c", 2, 0),
    );
    assert_fails(&scenario, "Lower of \"c\" returned \"c\"");
}
