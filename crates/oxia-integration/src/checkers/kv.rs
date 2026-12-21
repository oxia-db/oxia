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

//! The records of single keys (chaos `basic-kv`): puts, deletes and gets by
//! key.
//!
//! # Rules
//!
//! - The puts of a key write values of their own (a rule of the harness: two
//!   puts of one value make the history ambiguous).
//! - A get sees the value of a put that is possibly current over the get's
//!   window ([`timeline`](super::timeline)): never a refused put's, never one
//!   that an acknowledged write certainly replaced before the get began, and
//!   never "absent" while an acknowledged put is definitely current. So an
//!   acknowledged write is never lost, and the final reads after `quiesced`
//!   see the last acknowledged write or a possible unknown one after it.
//! - The version a get sees is the one its put was acknowledged with; for an
//!   unknown put, a version id above every acknowledged put of the key that
//!   was certainly applied before it.
//! - `modifications_count + 1` of a record lies between the puts that must
//!   be in it since the key was last absent and those that may be: so a put
//!   and its unknown retry may count 1 or 2 (oxia#2203), and no put is
//!   applied twice.
//! - A version: modified at or after created, both equal for a new record;
//!   no session or client identity on a record that isn't ephemeral; the
//!   session of the put on one that is.
//! - No two puts of a key, and no two acknowledged puts of a shard, have one
//!   version id; a put acknowledged before another one began has the lower
//!   version id.
//! - A delete that found the key did so while it can have existed; one that
//!   found nothing, while it can have been absent.
//!
//! # What it allows and misses
//!
//! An unknown write may take effect at any point of its window or never, so a
//! history passes if each read has *some* write that can be current. The
//! rules are per key and per read: a history whose reads need incompatible
//! orders of the same unknown writes, or whose keys need a cross-key order,
//! passes. Keys a sequence assigns are left to [`sequences`](super::sequences)
//! and reads by a secondary index to
//! [`secondary_index`](super::secondary_index).

use std::collections::BTreeMap;

use super::history::{
    Comparison, History, Operation, OperationId, Outcome, Record, Refusal, Request, Response,
    ShardId, Version,
};
use super::timeline::{SessionEnds, Timeline, Timelines, Window, acked_version};
use super::violation::{Checker, Violation};

/// Checks the records of single keys.
#[must_use]
pub fn check(history: &History) -> Vec<Violation> {
    let timelines = Timelines::new(history, SessionEnds::Anytime);
    let mut violations = Vec::new();
    check_versions(history, &timelines, &mut violations);
    for operation in &history.operations {
        check_operation(history, &timelines, operation, &mut violations);
    }
    violations
}

fn check_operation(
    history: &History,
    timelines: &Timelines<'_>,
    operation: &Operation,
    violations: &mut Vec<Violation>,
) {
    let window = Window::of(operation, history.quiesced);
    let violation = |key: &str, message: String| Violation {
        checker: Checker::Kv,
        key: Some(key.to_owned()),
        operations: vec![operation.id],
        message,
    };
    match (&operation.request, &operation.outcome) {
        (Request::Put(put), Outcome::Acked(Response::Put { key, version }))
            if put.sequence_deltas.is_empty() =>
        {
            if *key != put.key {
                violations.push(violation(
                    &put.key,
                    format!("the put returned the key {key:?}"),
                ));
            }
            let timeline = timelines.timeline(&put.key);
            let index = timeline.and_then(|timeline| timeline.put_of_value(&put.value));
            if let (Some(timeline), Some(index)) = (timeline, index) {
                let window = Window {
                    excluding: None,
                    ..window
                };
                if let Some(message) = check_modifications(timeline, index, version, window) {
                    violations.push(violation(&put.key, message));
                }
            }
            if let Some(message) = check_metadata(version, put.session) {
                violations.push(violation(&put.key, message));
            }
        }
        (Request::Get(get), outcome)
            if get.comparison == Comparison::Equal && get.index.is_none() =>
        {
            let message = match outcome {
                Outcome::Acked(Response::Record(record)) if record.key != get.key => {
                    Some(format!("the get returned the record of {:?}", record.key))
                }
                Outcome::Acked(Response::Record(record)) => check_record(timelines, record, window),
                Outcome::Refused(Refusal::KeyNotFound) => check_absent(timelines, &get.key, window),
                _ => None,
            };
            if let Some(message) = message {
                violations.push(violation(&get.key, message));
            }
        }
        (Request::Delete { key, .. }, outcome) if !timelines.is_sequence_key(key) => {
            let timeline = timelines.timeline(key);
            let message = match outcome {
                Outcome::Acked(_)
                    if timeline.is_none_or(|timeline| timeline.is_definitely_absent(window)) =>
                {
                    Some("the delete found a record while the key was absent".to_owned())
                }
                Outcome::Refused(Refusal::KeyNotFound)
                    if timeline.is_some_and(|timeline| timeline.is_definitely_present(window)) =>
                {
                    Some(
                        "the delete found nothing while an acknowledged put was current".to_owned(),
                    )
                }
                _ => None,
            };
            if let Some(message) = message {
                violations.push(violation(key, message));
            }
        }
        _ => {}
    }
}

/// What is wrong with `record`, which a read returned within `window`, if
/// anything. Shared with the checkers of ranges and secondary indexes.
pub(in crate::checkers) fn check_record(
    timelines: &Timelines<'_>,
    record: &Record,
    window: Window,
) -> Option<String> {
    let Some(timeline) = timelines.timeline(&record.key) else {
        if timelines.is_sequence_key(&record.key) {
            return None;
        }
        return Some(format!("{} is the value of no put", show(&record.value)));
    };
    let Some(index) = timeline.put_of_value(&record.value) else {
        if timeline.refused_put_of_value(&record.value).is_some() {
            return Some(format!(
                "the refused put of {} is visible",
                show(&record.value)
            ));
        }
        return Some(format!("{} is the value of no put", show(&record.value)));
    };
    if !timeline.is_possibly_current(index, window) {
        return Some(format!(
            "the put of {} can't be current: a later acknowledged write replaced it",
            show(&record.value)
        ));
    }
    let write = &timeline.writes()[index];
    if let Some(acked) = acked_version(write.operation) {
        if *acked != record.version {
            return Some(format!(
                "the put of {} was acknowledged with {acked:?}, a read shows {:?}",
                show(&record.value),
                record.version
            ));
        }
        return None;
    }
    let earlier = timeline.writes().iter().filter_map(|other| {
        let surely_before = other.end < write.start || other.end < window.from;
        acked_version(other.operation).filter(|_| other.is_put() && surely_before)
    });
    for version in earlier {
        if version.version_id >= record.version.version_id {
            return Some(format!(
                "version {} of {} is not after the acknowledged version {}",
                record.version.version_id,
                show(&record.value),
                version.version_id
            ));
        }
    }
    check_modifications(timeline, index, &record.version, window)
}

/// What is wrong with a read that found `key` absent within `window`.
pub(in crate::checkers) fn check_absent(
    timelines: &Timelines<'_>,
    key: &str,
    window: Window,
) -> Option<String> {
    timelines
        .timeline(key)
        .filter(|timeline| timeline.is_definitely_present(window))
        .map(|_| "the key is absent while an acknowledged put is current".to_owned())
}

fn check_modifications(
    timeline: &Timeline<'_>,
    index: usize,
    version: &Version,
    window: Window,
) -> Option<String> {
    let (must, may) = timeline.modifications_bounds(index, window);
    let applied = usize::try_from(version.modifications_count.saturating_add(1)).unwrap_or(0);
    (applied < must || applied > may).then(|| {
        format!(
            "modifications_count {} says {applied} puts made the record, of {must} that must and \
             {may} that may",
            version.modifications_count
        )
    })
}

fn check_metadata(version: &Version, session: Option<super::history::SessionId>) -> Option<String> {
    if version.modified_timestamp < version.created_timestamp {
        return Some(format!("{version:?} was modified before it was created"));
    }
    if version.modifications_count == 0 && version.modified_timestamp != version.created_timestamp {
        return Some(format!("{version:?} is new, but its timestamps differ"));
    }
    if version.session_id != session {
        return Some(format!(
            "{version:?} has the session {:?}",
            version.session_id
        ));
    }
    if session.is_none() && version.client_identity.is_some() {
        return Some(format!(
            "{version:?} is not ephemeral, but has a client identity"
        ));
    }
    None
}

fn check_versions(history: &History, timelines: &Timelines<'_>, violations: &mut Vec<Violation>) {
    for (key, timeline) in timelines.keys() {
        check_unique_values(key, timeline, violations);
        let mut by_id: BTreeMap<i64, usize> = BTreeMap::new();
        for index in 0..timeline.writes().len() {
            let Some(version) = timeline
                .version(index)
                .filter(|_| timeline.writes()[index].is_put())
            else {
                continue;
            };
            if let Some(&other) = by_id.get(&version.version_id) {
                violations.push(Violation {
                    checker: Checker::Kv,
                    key: Some(key.to_owned()),
                    operations: ids(timeline, &[other, index]),
                    message: format!("two puts have the version id {}", version.version_id),
                });
            } else {
                by_id.insert(version.version_id, index);
            }
        }
    }
    let acked: Vec<(&Operation, &str, &Version)> = history
        .operations
        .iter()
        .filter_map(|operation| match (&operation.request, &operation.outcome) {
            (Request::Put(_), Outcome::Acked(Response::Put { key, version })) => {
                Some((operation, key.as_str(), version))
            }
            _ => None,
        })
        .collect();
    let mut by_shard: BTreeMap<(ShardId, i64), OperationId> = BTreeMap::new();
    for (operation, key, version) in &acked {
        if let Some(shard) = operation.shard
            && let Some(other) = by_shard.insert((shard, version.version_id), operation.id)
        {
            violations.push(Violation {
                checker: Checker::Kv,
                key: Some((*key).to_owned()),
                operations: vec![other, operation.id],
                message: format!(
                    "two puts of shard {} have the version id {}",
                    shard.0, version.version_id
                ),
            });
        }
    }
    for (earlier, earlier_key, earlier_version) in &acked {
        for (later, later_key, later_version) in &acked {
            let related = earlier_key == later_key
                || (earlier.shard.is_some() && earlier.shard == later.shard);
            if related
                && earlier
                    .completed
                    .is_some_and(|completed| completed < later.invoked)
                && earlier_version.version_id >= later_version.version_id
            {
                violations.push(Violation {
                    checker: Checker::Kv,
                    key: Some((*later_key).to_owned()),
                    operations: vec![earlier.id, later.id],
                    message: format!(
                        "version id {} is not after {}, acknowledged before the put began",
                        later_version.version_id, earlier_version.version_id
                    ),
                });
            }
        }
    }
}

fn check_unique_values(key: &str, timeline: &Timeline<'_>, violations: &mut Vec<Violation>) {
    let mut seen: BTreeMap<&[u8], OperationId> = BTreeMap::new();
    let puts = timeline
        .writes()
        .iter()
        .filter_map(|write| match &write.operation?.request {
            Request::Put(put) if write.is_put() => {
                Some((write.operation?.id, put.value.as_slice()))
            }
            _ => None,
        });
    for (id, value) in puts {
        if let Some(other) = seen.insert(value, id) {
            violations.push(Violation {
                checker: Checker::Kv,
                key: Some(key.to_owned()),
                operations: vec![other, id],
                message: format!(
                    "two puts wrote {}: the history can't tell them apart",
                    show(value)
                ),
            });
        }
    }
}

fn ids(timeline: &Timeline<'_>, indexes: &[usize]) -> Vec<OperationId> {
    indexes
        .iter()
        .filter_map(|&index| timeline.writes()[index].operation_id())
        .collect()
}

/// A value, for a message.
pub(in crate::checkers) fn show(value: &[u8]) -> String {
    format!("{:?}", String::from_utf8_lossy(value))
}

#[cfg(test)]
mod tests;
