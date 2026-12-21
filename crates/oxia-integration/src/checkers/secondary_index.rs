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

//! Gets, lists and scans by a secondary index (chaos `secondary-index`).
//!
//! Oxia's contract, from Go's secondary indexes: a record gives an index one
//! entry per distinct secondary key, which a put replaces and a delete
//! removes with the record. A list or a scan of an index returns one primary
//! key, or record, per entry whose secondary key is in its range.
//!
//! # Rules
//!
//! - A get by an index returns a record that a get by key may see
//!   ([`kv`](super::kv)), written by a put that gave it that secondary key.
//!   It finds nothing only if no key definitely holds a record with that
//!   secondary key.
//! - A list or a scan of an index returns a primary key at most as many
//!   times as a record of that key that can be current has secondary keys in
//!   the range, and exactly that many times when every record that can be
//!   current has as many; it returns no key that no put named. A scan's
//!   records hold what a get may see, from a put with a secondary key in the
//!   range.
//! - A call with a partition key must return the keys whose puts all had it.
//!
//! # What it allows and misses
//!
//! A record that a write in flight may change can count as either version.
//! The order of the entries (by secondary key, then primary key) isn't
//! checked, nor the gets by floor, ceiling, lower or higher of an index.
//! Secondary keys are compared in Oxia's order of keys, which is the
//! index's order for secondary keys without a `/`.

use std::collections::BTreeSet;

use super::history::{
    Comparison, History, Operation, Outcome, Put, Record, Refusal, Request, Response, Scan,
};
use super::key_order;
use super::kv::check_record;
use super::timeline::{Effect, SessionEnds, Timeline, Timelines, Window};
use super::violation::{Checker, Violation};

/// Checks the reads by secondary indexes.
#[must_use]
pub fn check(history: &History) -> Vec<Violation> {
    let timelines = Timelines::new(history, SessionEnds::Anytime);
    let mut violations = Vec::new();
    for operation in &history.operations {
        let messages = check_operation(&timelines, operation, history);
        violations.extend(messages.into_iter().map(|message| Violation {
            checker: Checker::SecondaryIndex,
            key: None,
            operations: vec![operation.id],
            message,
        }));
    }
    violations
}

fn check_operation(
    timelines: &Timelines<'_>,
    operation: &Operation,
    history: &History,
) -> Vec<String> {
    let window = Window::of(operation, history.quiesced);
    match (&operation.request, &operation.outcome) {
        (Request::Get(get), outcome) if get.comparison == Comparison::Equal => {
            let Some(index) = get.index.as_deref() else {
                return Vec::new();
            };
            match outcome {
                Outcome::Acked(Response::Record(record)) => {
                    check_indexed_record(timelines, record, window, |put| {
                        entries(put, index).any(|key| key == get.key)
                    })
                }
                Outcome::Refused(Refusal::KeyNotFound) => timelines
                    .keys()
                    .into_iter()
                    .filter(|(_, timeline)| {
                        is_routed(timeline, get.partition_key.as_deref())
                            && every_current_put(timeline, window, |put| {
                                entries(put, index).any(|key| key == get.key)
                            })
                    })
                    .map(|(key, _)| {
                        format!("{index}/{:?} found nothing while {key:?} has it", get.key)
                    })
                    .collect(),
                _ => Vec::new(),
            }
        }
        (Request::List(scan), Outcome::Acked(Response::Keys(keys))) => {
            let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
            check_scan(timelines, scan, &keys, window)
        }
        (Request::RangeScan(scan), Outcome::Acked(Response::Records(records))) => {
            let Some(index) = scan.index.as_deref() else {
                return Vec::new();
            };
            let keys: Vec<&str> = records.iter().map(|record| record.key.as_str()).collect();
            let mut messages = check_scan(timelines, scan, &keys, window);
            for record in records {
                messages.extend(check_indexed_record(timelines, record, window, |put| {
                    in_range(put, index, scan) > 0
                }));
            }
            messages
        }
        _ => Vec::new(),
    }
}

/// What is wrong with a record that a read by an index returned: what a get
/// by key can't see, or a put that `matches` rejects.
fn check_indexed_record(
    timelines: &Timelines<'_>,
    record: &Record,
    window: Window,
    matches: impl Fn(&Put) -> bool,
) -> Vec<String> {
    if let Some(message) = check_record(timelines, record, window) {
        return vec![message];
    }
    let put = timelines.timeline(&record.key).and_then(|timeline| {
        let index = timeline.put_of_value(&record.value)?;
        match timeline.writes()[index].effect {
            Effect::Put(put) => Some(put),
            _ => None,
        }
    });
    match put {
        Some(put) if !matches(put) => vec![format!(
            "the record of {:?} has no matching secondary key",
            record.key
        )],
        _ => Vec::new(),
    }
}

fn check_scan(
    timelines: &Timelines<'_>,
    scan: &Scan,
    keys: &[&str],
    window: Window,
) -> Vec<String> {
    let Some(index) = scan.index.as_deref() else {
        return Vec::new();
    };
    let mut messages = Vec::new();
    let returned: BTreeSet<&str> = keys.iter().copied().collect();
    for key in &returned {
        if timelines.timeline(key).is_none() && !timelines.is_sequence_key(key) {
            messages.push(format!("{key:?} is a key no put named"));
        }
    }
    for (key, timeline) in timelines.keys() {
        let count = keys.iter().filter(|returned| **returned == key).count();
        let counts: Vec<usize> = timeline
            .possibly_current(window)
            .map(|current| match timeline.writes()[current].effect {
                Effect::Put(put) => in_range(put, index, scan),
                _ => 0,
            })
            .collect();
        let most = counts.iter().copied().max().unwrap_or(0);
        if count > most {
            messages.push(format!("{key:?} is returned {count} times, at most {most}"));
        }
        let exact = counts
            .first()
            .copied()
            .filter(|first| counts.iter().all(|other| other == first));
        if let Some(exact) = exact
            && count < exact
            && is_routed(timeline, scan.partition_key.as_deref())
        {
            messages.push(format!("{key:?} is returned {count} times, not {exact}"));
        }
    }
    messages
}

/// Whether every write that can be current over `window` is a put that
/// `matches` accepts.
fn every_current_put(
    timeline: &Timeline<'_>,
    window: Window,
    matches: impl Fn(&Put) -> bool,
) -> bool {
    let mut current = timeline.possibly_current(window).peekable();
    current.peek().is_some()
        && current.all(|index| match timeline.writes()[index].effect {
            Effect::Put(put) => matches(put),
            _ => false,
        })
}

/// The distinct secondary keys that `put` gives `index`.
fn entries<'a>(put: &'a Put, index: &'a str) -> impl Iterator<Item = &'a str> + 'a {
    let keys: BTreeSet<&str> = put
        .secondary_indexes
        .iter()
        .filter(|entry| entry.index == index)
        .map(|entry| entry.key.as_str())
        .collect();
    keys.into_iter()
}

/// How many entries of `index` that `put` gives lie in the range of `scan`.
fn in_range(put: &Put, index: &str, scan: &Scan) -> usize {
    entries(put, index)
        .filter(|key| key_order::in_range(key, &scan.min, &scan.max))
        .count()
}

/// Whether a call with `partition_key` reads the shard of every put of
/// `timeline`.
fn is_routed(timeline: &Timeline<'_>, partition_key: Option<&str>) -> bool {
    partition_key.is_none_or(|partition_key| {
        timeline.writes().iter().all(|write| match write.effect {
            Effect::Put(put) => put.partition_key.as_deref() == Some(partition_key),
            _ => true,
        })
    })
}

#[cfg(test)]
mod tests;
