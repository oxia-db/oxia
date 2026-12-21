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

use crate::checkers::history::{Outcome, Request, SessionId, Time};
use crate::checkers::tests::fixtures::{
    Scenario, delete, delete_range, done, put, put_acked, put_request,
};

use super::*;

fn window(from: u64, to: u64) -> Window {
    Window {
        from: Time::from_millis(from),
        to: Time::from_millis(to),
        excluding: None,
    }
}

fn current(timeline: &Timeline<'_>, from: u64, to: u64) -> Vec<String> {
    timeline
        .possibly_current(window(from, to))
        .map(|index| match timeline.writes()[index].effect {
            Effect::Initial => "initial".to_owned(),
            Effect::Put(put) => String::from_utf8_lossy(&put.value).into_owned(),
            Effect::Delete => "delete".to_owned(),
            Effect::SessionEnd => "session end".to_owned(),
        })
        .collect()
}

#[test]
fn test_timeline_starts_absent() {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "1"), put_acked("a", 1, 0));
    let timelines = Timelines::new(scenario.history(), SessionEnds::Anytime);
    let timeline = timelines.timeline("a").expect("written");
    assert_eq!(current(timeline, 1, 5), ["initial"]);
    assert!(timeline.is_definitely_absent(window(1, 5)));
    assert_eq!(current(timeline, 15, 16), ["initial", "1"]);
    assert!(!timeline.is_definitely_present(window(15, 16)));
    assert!(!timeline.is_definitely_absent(window(15, 16)));
    assert_eq!(current(timeline, 25, 30), ["1"]);
    assert!(timeline.is_definitely_present(window(25, 30)));
    assert!(timelines.timeline("b").is_none());
}

#[test]
fn test_timeline_keeps_an_unknown_write_possible_until_quiesced() {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "1"), put_acked("a", 1, 0));
    scenario.op(30, 40, put("a", "2"), Outcome::Unknown);
    scenario.op(50, 60, put("a", "3"), put_acked("a", 3, 1));
    scenario.quiesce(1_000);
    let timelines = Timelines::new(scenario.history(), SessionEnds::Anytime);
    let timeline = timelines.timeline("a").expect("written");
    // The unknown put may land after the acknowledged one that follows it
    assert_eq!(current(timeline, 70, 80), ["2", "3"]);
    assert!(timeline.is_definitely_present(window(70, 80)));
    assert!(!timeline.is_definitely_absent(window(70, 80)));
}

#[test]
fn test_timeline_leaves_out_refused_writes() {
    let mut scenario = Scenario::new();
    scenario.op(
        10,
        20,
        put("a", "1"),
        crate::checkers::tests::fixtures::unexpected_version(),
    );
    let timelines = Timelines::new(scenario.history(), SessionEnds::Anytime);
    let timeline = timelines.timeline("a").expect("named");
    assert_eq!(current(timeline, 30, 40), ["initial"]);
    assert!(timeline.put_of_value(b"1").is_none());
    assert!(timeline.refused_put_of_value(b"1").is_some());
}

#[test]
fn test_timeline_covers_a_key_with_a_delete_range() {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("/a/1", "1"), put_acked("/a/1", 1, 0));
    scenario.op(10, 20, put("/b", "2"), put_acked("/b", 2, 0));
    scenario.op(30, 40, delete_range("/a/", "/a/~"), done());
    let timelines = Timelines::new(scenario.history(), SessionEnds::Anytime);
    assert!(
        timelines
            .timeline("/a/1")
            .expect("written")
            .is_definitely_absent(window(50, 60))
    );
    assert!(
        timelines
            .timeline("/b")
            .expect("written")
            .is_definitely_present(window(50, 60))
    );
}

#[test]
fn test_timeline_ends_an_ephemeral_record_at_any_time() {
    let mut scenario = Scenario::new();
    let mut ephemeral = put_request("a", "1");
    ephemeral.session = Some(SessionId(1));
    scenario.op(10, 20, Request::Put(ephemeral), put_acked("a", 1, 0));
    let anytime = Timelines::new(scenario.history(), SessionEnds::Anytime);
    let timeline = anytime.timeline("a").expect("written");
    assert_eq!(current(timeline, 30, 40), ["1", "session end"]);
    let ignored = Timelines::new(scenario.history(), SessionEnds::Ignored);
    let timeline = ignored.timeline("a").expect("written");
    assert_eq!(current(timeline, 30, 40), ["1"]);
}

#[test]
fn test_timeline_window_leaves_out_its_own_operation() {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "1"), put_acked("a", 1, 0));
    let id = scenario.op(30, 40, delete("a"), done());
    let timelines = Timelines::new(scenario.history(), SessionEnds::Anytime);
    let timeline = timelines.timeline("a").expect("written");
    let operation = &scenario.history().operations[1];
    assert_eq!(operation.id, id);
    let own = Window::of(operation, scenario.history().quiesced);
    assert!(timeline.is_definitely_present(own));
    assert!(!timeline.is_definitely_present(window(30, 40)));
}

#[test]
fn test_timeline_bounds_the_modifications() {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "1"), put_acked("a", 1, 0));
    scenario.op(30, 40, put("a", "2"), Outcome::Unknown);
    scenario.op(50, 60, put("a", "3"), put_acked("a", 3, 1));
    let timelines = Timelines::new(scenario.history(), SessionEnds::Anytime);
    let timeline = timelines.timeline("a").expect("written");
    let third = timeline.put_of_value(b"3").expect("written");
    assert_eq!(timeline.modifications_bounds(third, window(50, 60)), (2, 3));
    let first = timeline.put_of_value(b"1").expect("written");
    assert_eq!(timeline.modifications_bounds(first, window(10, 20)), (1, 1));
}

#[test]
fn test_timeline_bounds_the_modifications_after_a_delete() {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "1"), put_acked("a", 1, 0));
    scenario.op(30, 40, delete("a"), done());
    scenario.op(50, 60, put("a", "2"), put_acked("a", 3, 0));
    scenario.op(55, 65, delete("a"), Outcome::Unknown);
    scenario.op(70, 80, put("a", "3"), put_acked("a", 5, 0));
    let timelines = Timelines::new(scenario.history(), SessionEnds::Anytime);
    let timeline = timelines.timeline("a").expect("written");
    let second = timeline.put_of_value(b"2").expect("written");
    assert_eq!(
        timeline.modifications_bounds(second, window(50, 60)),
        (1, 1)
    );
    // The unknown delete may or may not separate "2" from "3"
    let third = timeline.put_of_value(b"3").expect("written");
    assert_eq!(timeline.modifications_bounds(third, window(70, 80)), (1, 2));
}

#[test]
fn test_timelines_know_the_keys_of_sequences() {
    let mut scenario = Scenario::new();
    let mut sequence = put_request("/seq", "1");
    sequence.sequence_deltas = vec![1];
    scenario.op(10, 20, Request::Put(sequence), Outcome::Unknown);
    scenario.op(10, 20, put("/b", "1"), Outcome::Unknown);
    scenario.op(10, 20, put("/a", "1"), Outcome::Unknown);
    let timelines = Timelines::new(scenario.history(), SessionEnds::Anytime);
    assert!(timelines.is_sequence_key("/seq-00000000000000000001"));
    assert!(!timelines.is_sequence_key("/seq"));
    assert!(!timelines.is_sequence_key("/sequel"));
    assert!(timelines.timeline("/seq").is_none());
    let keys: Vec<&str> = timelines.keys().iter().map(|(key, _)| *key).collect();
    assert_eq!(keys, ["/a", "/b"]);
}

#[test]
fn test_timelines_learn_the_versions_that_reads_show() {
    let mut scenario = Scenario::new();
    scenario.op(10, 20, put("a", "1"), Outcome::Unknown);
    scenario.op(
        30,
        40,
        crate::checkers::tests::fixtures::get("a"),
        crate::checkers::tests::fixtures::found("a", "1", 7, 0),
    );
    let timelines = Timelines::new(scenario.history(), SessionEnds::Anytime);
    let timeline = timelines.timeline("a").expect("written");
    let index = timeline.put_of_value(b"1").expect("written");
    assert_eq!(
        timeline.version(index).map(|version| version.version_id),
        Some(7)
    );
}

#[test]
fn test_timelines_leave_out_the_keys_of_sequences() {
    let mut scenario = Scenario::new();
    let mut sequence = put_request("/seq", "1");
    sequence.sequence_deltas = vec![1];
    scenario.op(10, 20, Request::Put(sequence), Outcome::Unknown);
    scenario.op(30, 40, delete("/seq-00000000000000000001"), done());
    let timelines = Timelines::new(scenario.history(), SessionEnds::Anytime);
    assert!(timelines.timeline("/seq-00000000000000000001").is_none());
}
