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

//! Conditional puts and deletes (chaos `versioning`).
//!
//! Oxia's contract, from Go's `applyPut` and `applyDelete`: a write that
//! expects a version applies only if the record is at it, and a put that
//! expects no record only if there is none; otherwise the shard refuses it
//! with `UnexpectedVersionId`, as it does a conditional delete of a missing
//! key (which may also report `KeyNotFound`).
//!
//! # Rules
//!
//! - A write acknowledged for version `v` found the record at `v`: some
//!   write that can be current over its window has version `v`, or a version
//!   no call learned. Its new version has a higher id, and one more
//!   modification than `v`'s, when `v` is known.
//! - A put acknowledged for no record found none: the key isn't definitely
//!   present, and its version has no modification.
//! - A refusal for version `v` happened while the record can have been at
//!   another version or absent; a refusal for no record, while it can have
//!   existed.
//! - No two writes replace one version: of the acknowledged ones, and the
//!   unknown puts that a read showed applied.
//! - A refused write is never visible (see [`kv`](super::kv), which also
//!   checks the values and versions that reads see).
//!
//! # What it allows and misses
//!
//! A write whose version no call learned (an unknown put never read) may be
//! the one a conditional write expected. Unknown deletes count as applied or
//! not, as needed. This is the chaos checker's model without its
//! checkpoints: a pending attempt that no read showed is "maybe applied", not
//! "never applied" (≠ chaos), so its checks at a checkpoint aren't made.

use std::collections::BTreeMap;

use super::history::{
    Expected, History, Operation, OperationId, Outcome, Refusal, Request, Response, Version,
};
use super::timeline::{Effect, SessionEnds, Timeline, Timelines, Window};
use super::violation::{Checker, Violation};

/// Checks the conditional writes.
#[must_use]
pub fn check(history: &History) -> Vec<Violation> {
    let timelines = Timelines::new(history, SessionEnds::Anytime);
    let mut violations = Vec::new();
    let mut consumers: BTreeMap<(&str, i64), Vec<OperationId>> = BTreeMap::new();
    for operation in &history.operations {
        let (key, expected) = match &operation.request {
            Request::Put(put) if put.sequence_deltas.is_empty() => (put.key.as_str(), put.expected),
            Request::Delete { key, expected } => (key.as_str(), *expected),
            _ => continue,
        };
        if expected == Expected::Any {
            continue;
        }
        let Some(timeline) = timelines.timeline(key) else {
            continue;
        };
        let window = Window::of(operation, history.quiesced);
        if let (Expected::Version(version_id), true) = (expected, is_applied(timeline, operation)) {
            consumers
                .entry((key, version_id))
                .or_default()
                .push(operation.id);
        }
        if let Some(message) = check_write(timeline, operation, expected, window) {
            violations.push(Violation {
                checker: Checker::Versioning,
                key: Some(key.to_owned()),
                operations: vec![operation.id],
                message,
            });
        }
    }
    for ((key, version_id), operations) in consumers {
        if operations.len() > 1 {
            violations.push(Violation {
                checker: Checker::Versioning,
                key: Some(key.to_owned()),
                operations,
                message: format!("two writes replaced version {version_id}"),
            });
        }
    }
    violations
}

fn check_write(
    timeline: &Timeline<'_>,
    operation: &Operation,
    expected: Expected,
    window: Window,
) -> Option<String> {
    let written = match &operation.outcome {
        Outcome::Acked(Response::Put { version, .. }) => Some(version),
        _ => None,
    };
    match (&operation.outcome, expected) {
        (Outcome::Acked(_), Expected::NotExists) => {
            if written.is_some_and(|version| version.modifications_count != 0) {
                return Some(format!("a put for no record made {written:?}"));
            }
            timeline
                .is_definitely_present(window)
                .then(|| "a put for no record applied while the key existed".to_owned())
        }
        (Outcome::Acked(_), Expected::Version(version_id)) => {
            let found = timeline.possibly_current(window).any(|index| {
                timeline.writes()[index].is_put()
                    && timeline
                        .version(index)
                        .is_none_or(|version| version.version_id == version_id)
            });
            if !found {
                return Some(format!(
                    "applied for version {version_id}, which can't be current"
                ));
            }
            let written = written?;
            check_successor(timeline, version_id, written)
        }
        (Outcome::Refused(Refusal::UnexpectedVersionId), Expected::Version(version_id)) => {
            let mut current = timeline.possibly_current(window).peekable();
            let at_version = current.peek().is_some()
                && current.all(|index| {
                    timeline.writes()[index].is_put()
                        && timeline
                            .version(index)
                            .is_some_and(|version| version.version_id == version_id)
                });
            at_version.then(|| format!("refused while the record was at version {version_id}"))
        }
        (Outcome::Refused(Refusal::UnexpectedVersionId), Expected::NotExists) => timeline
            .is_definitely_absent(window)
            .then(|| "refused for no record while the key was absent".to_owned()),
        _ => None,
    }
}

/// What is wrong with `written`, the version a write for `version_id` made.
fn check_successor(timeline: &Timeline<'_>, version_id: i64, written: &Version) -> Option<String> {
    if written.version_id <= version_id {
        return Some(format!(
            "version {} replaced version {version_id}",
            written.version_id
        ));
    }
    let predecessor = (0..timeline.writes().len())
        .filter(|&index| timeline.writes()[index].is_put())
        .find_map(|index| {
            timeline
                .version(index)
                .filter(|version| version.version_id == version_id)
        })?;
    (written.modifications_count != predecessor.modifications_count + 1).then(|| {
        format!(
            "modifications_count {} after version {version_id} with {}",
            written.modifications_count, predecessor.modifications_count
        )
    })
}

/// Whether the write took effect, as far as the history shows: acknowledged,
/// or an unknown put whose version a read showed.
fn is_applied(timeline: &Timeline<'_>, operation: &Operation) -> bool {
    match (&operation.outcome, &operation.request) {
        (Outcome::Acked(_), _) => true,
        (Outcome::Unknown, Request::Put(put)) => {
            timeline.put_of_value(&put.value).is_some_and(|index| {
                matches!(timeline.writes()[index].effect, Effect::Put(_))
                    && timeline.version(index).is_some()
            })
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests;
