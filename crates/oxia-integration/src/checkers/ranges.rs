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

//! Lists, range scans, and the gets by floor, ceiling, lower and higher
//! (chaos `basic-kv`), in Oxia's order of keys ([`key_order`]).
//!
//! # Rules
//!
//! - A list or a scan returns its keys in Oxia's order, each once, each in
//!   its range; none that is definitely absent over its window, none that no
//!   put named; and every key of its range that is definitely present. A
//!   scan's records hold what a get of their key may see
//!   ([`kv`](super::kv)).
//! - A get by floor, ceiling, lower or higher returns a key on the right
//!   side of its key, with a record a get may see, and no definitely present
//!   key closer to its key; it finds nothing only if no key on that side is
//!   definitely present.
//! - A call with a partition key reads one shard: it must return the
//!   definitely present keys whose puts all had that partition key, and may
//!   return others of its range.
//!
//! # What it allows and misses
//!
//! A key that a write in flight, an unknown write or the end of a session
//! may change can be in or out. The result is checked as the client merged
//! it, so a merge bug of the client reads as a server bug; checking each
//! shard's page needs the client to record the pages. Keys a sequence may
//! have assigned are allowed but not required.

use super::history::{
    Comparison, History, Operation, Outcome, Record, Refusal, Request, Response, Scan,
};
use super::key_order;
use super::kv::check_record;
use super::timeline::{Effect, SessionEnds, Timeline, Timelines, Window};
use super::violation::{Checker, Violation};

/// Checks the lists, scans and ordered gets.
#[must_use]
pub fn check(history: &History) -> Vec<Violation> {
    let timelines = Timelines::new(history, SessionEnds::Anytime);
    let mut violations = Vec::new();
    for operation in &history.operations {
        let window = Window::of(operation, history.quiesced);
        let messages = match (&operation.request, &operation.outcome) {
            (Request::List(scan), Outcome::Acked(Response::Keys(keys))) if scan.index.is_none() => {
                let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
                check_scan(&timelines, scan, &keys, window)
            }
            (Request::RangeScan(scan), Outcome::Acked(Response::Records(records)))
                if scan.index.is_none() =>
            {
                let keys: Vec<&str> = records.iter().map(|record| record.key.as_str()).collect();
                let mut messages = check_scan(&timelines, scan, &keys, window);
                messages.extend(
                    records
                        .iter()
                        .filter_map(|record| check_record(&timelines, record, window)),
                );
                messages
            }
            (Request::Get(get), outcome)
                if get.index.is_none() && get.comparison != Comparison::Equal =>
            {
                let found = match outcome {
                    Outcome::Acked(Response::Record(record)) => Some(Some(record)),
                    Outcome::Refused(Refusal::KeyNotFound) => Some(None),
                    _ => None,
                };
                found
                    .map(|found| check_ordered_get(&timelines, operation, window, found))
                    .unwrap_or_default()
            }
            _ => Vec::new(),
        };
        violations.extend(messages.into_iter().map(|message| Violation {
            checker: Checker::Ranges,
            key: None,
            operations: vec![operation.id],
            message,
        }));
    }
    violations
}

fn check_scan(
    timelines: &Timelines<'_>,
    scan: &Scan,
    keys: &[&str],
    window: Window,
) -> Vec<String> {
    let mut messages = Vec::new();
    for pair in keys.windows(2) {
        if key_order::compare(pair[0], pair[1]).is_ge() {
            messages.push(format!("{:?} comes before {:?}", pair[0], pair[1]));
        }
    }
    for key in keys {
        if !key_order::in_range(key, &scan.min, &scan.max) {
            messages.push(format!(
                "{key:?} is outside [{:?}, {:?})",
                scan.min, scan.max
            ));
        }
        match timelines.timeline(key) {
            None if timelines.is_sequence_key(key) => {}
            None => messages.push(format!("{key:?} is a key no put named")),
            Some(timeline) if timeline.is_definitely_absent(window) => {
                messages.push(format!("{key:?} is listed while absent"));
            }
            Some(_) => {}
        }
    }
    for (key, timeline) in timelines.keys() {
        if key_order::in_range(key, &scan.min, &scan.max)
            && is_required(timeline, scan.partition_key.as_deref(), window)
            && !keys.contains(&key)
        {
            messages.push(format!("{key:?} is missing while present"));
        }
    }
    messages
}

fn check_ordered_get(
    timelines: &Timelines<'_>,
    operation: &Operation,
    window: Window,
    found: Option<&Record>,
) -> Vec<String> {
    let Request::Get(get) = &operation.request else {
        return Vec::new();
    };
    let (key, comparison) = (get.key.as_str(), get.comparison);
    let partition_key = get.partition_key.as_deref();
    let mut messages = Vec::new();
    if let Some(record) = found {
        if !is_on_side(&record.key, key, comparison) {
            messages.push(format!(
                "{comparison:?} of {key:?} returned {:?}",
                record.key
            ));
        }
        messages.extend(check_record(timelines, record, window));
    }
    for (candidate, timeline) in timelines.keys() {
        let closer =
            found.is_none_or(|record| is_on_side(candidate, &record.key, closer_side(comparison)));
        if candidate != found.map_or("", |record| record.key.as_str())
            && is_on_side(candidate, key, comparison)
            && closer
            && is_required(timeline, partition_key, window)
        {
            messages.push(format!(
                "{comparison:?} of {key:?} skipped {candidate:?}, which is present"
            ));
        }
    }
    messages
}

/// Whether `candidate` lies on the side of `key` that `comparison` reads.
fn is_on_side(candidate: &str, key: &str, comparison: Comparison) -> bool {
    let order = key_order::compare(candidate, key);
    match comparison {
        Comparison::Equal => order.is_eq(),
        Comparison::Floor => order.is_le(),
        Comparison::Ceiling => order.is_ge(),
        Comparison::Lower => order.is_lt(),
        Comparison::Higher => order.is_gt(),
    }
}

/// The side of a result on which a closer key lies.
fn closer_side(comparison: Comparison) -> Comparison {
    match comparison {
        Comparison::Floor | Comparison::Lower => Comparison::Higher,
        Comparison::Ceiling | Comparison::Higher => Comparison::Lower,
        Comparison::Equal => Comparison::Equal,
    }
}

/// Whether a read with `partition_key` must return the key of `timeline`
/// within `window`.
fn is_required(timeline: &Timeline<'_>, partition_key: Option<&str>, window: Window) -> bool {
    let routed = partition_key.is_none_or(|partition_key| {
        timeline
            .writes()
            .iter()
            .filter(|write| write.is_put())
            .all(|write| {
                matches!(write.effect, Effect::Put(put)
                if put.partition_key.as_deref() == Some(partition_key))
            })
    });
    routed && timeline.is_definitely_present(window)
}

#[cfg(test)]
mod tests;
