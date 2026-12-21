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

//! The keys that sequences assign, and their update streams (chaos
//! `sequences`).
//!
//! Oxia's contract, from Go's `applyPut`: a put with sequence deltas to a
//! prefix (and a partition key) writes the key `prefix-%020d[-%020d...]`,
//! whose parts are the last key's plus the deltas, from zero. So every
//! applied put of a sequence adds its deltas once, and the key of a put is
//! the sum of the deltas of the puts applied up to it.
//!
//! # Rules
//!
//! - An acknowledged key parses as one of its sequence, and no two puts get
//!   one key.
//! - Each part of an acknowledged key lies between its own delta plus those
//!   of the acknowledged puts that completed before it was sent, and its own
//!   delta plus those of every put, not refused, sent before it completed.
//!   A put acknowledged before another was sent has the lower key.
//! - When the puts of a sequence all have the same deltas, each key is `k`
//!   times them for one `k`, and the positions below the highest
//!   acknowledged one that no acknowledged put holds are at most the unknown
//!   puts sent before it completed. An unknown put may also land above it
//!   (≠ chaos).
//! - A read of a sequence's key sees a value of a put of that sequence, not
//!   refused; the key of that put, if acknowledged; and one value at one key
//!   only.
//! - Per subscription, the updates of a sequence parse, never go back, and
//!   never pass the sum of the deltas of the puts not refused. A
//!   subscription open at the end delivered the highest acknowledged key, or
//!   one after it.
//!
//! # What it allows and misses
//!
//! Unknown puts take any position the sums allow. With mixed deltas, a key is
//! only checked against the sums, not against the subsets of puts that could
//! make it.

use std::collections::BTreeMap;

use super::history::{
    History, Operation, OperationId, Outcome, Put, Record, Request, Response, SequenceUpdate,
};
use super::violation::{Checker, Violation};

/// The puts of each sequence, by prefix and partition key.
type Sequences<'a> = BTreeMap<(&'a str, Option<&'a str>), Vec<(&'a Operation, &'a Put)>>;

/// Checks the sequences.
#[must_use]
pub fn check(history: &History) -> Vec<Violation> {
    let mut sequences: Sequences<'_> = BTreeMap::new();
    for operation in &history.operations {
        if let Request::Put(put) = &operation.request
            && !put.sequence_deltas.is_empty()
        {
            sequences
                .entry((put.key.as_str(), put.partition_key.as_deref()))
                .or_default()
                .push((operation, put));
        }
    }
    let mut violations = Vec::new();
    for puts in sequences.values() {
        let sequence = Sequence { puts };
        sequence.check_keys(&mut violations);
        sequence.check_updates(history, &mut violations);
    }
    check_reads(history, &sequences, &mut violations);
    violations
}

/// The puts of one sequence: one prefix and partition key.
struct Sequence<'a, 'b> {
    puts: &'b [(&'a Operation, &'a Put)],
}

impl<'a> Sequence<'a, '_> {
    fn prefix(&self) -> &'a str {
        &self.puts[0].1.key
    }

    fn parts(&self) -> usize {
        self.puts[0].1.sequence_deltas.len()
    }

    /// The acknowledged puts with their keys' parts, or a violation for a
    /// key that doesn't parse.
    fn acked(&self, violations: &mut Vec<Violation>) -> Vec<(&'a Operation, &'a Put, Vec<u64>)> {
        let mut acked = Vec::new();
        for (operation, put) in self.puts {
            let Outcome::Acked(Response::Put { key, .. }) = &operation.outcome else {
                continue;
            };
            match parse(self.prefix(), self.parts(), key) {
                Some(values) => acked.push((*operation, *put, values)),
                None => violations.push(violation(
                    self.prefix(),
                    vec![operation.id],
                    format!("{key:?} is no key of the sequence"),
                )),
            }
        }
        acked
    }

    fn check_keys(&self, violations: &mut Vec<Violation>) {
        let acked = self.acked(violations);
        let mut keys: BTreeMap<&[u64], OperationId> = BTreeMap::new();
        for (operation, put, values) in &acked {
            if let Some(other) = keys.insert(values.as_slice(), operation.id) {
                violations.push(violation(
                    self.prefix(),
                    vec![other, operation.id],
                    format!("two puts got the key {values:?}"),
                ));
            }
            let completed = operation.completed.unwrap_or(operation.invoked);
            for part in 0..self.parts() {
                let delta = |put: &Put| put.sequence_deltas.get(part).copied().unwrap_or(0);
                let before = acked
                    .iter()
                    .filter(|(other, ..)| {
                        other.completed.is_some_and(|done| done < operation.invoked)
                    })
                    .map(|(_, other, _)| delta(other));
                let lowest = delta(put) + before.sum::<u64>();
                let possible = self
                    .puts
                    .iter()
                    .filter(|(other, _)| {
                        other.id != operation.id
                            && !matches!(other.outcome, Outcome::Refused(_))
                            && other.invoked < completed
                    })
                    .map(|(_, other)| delta(other));
                let highest = delta(put) + possible.sum::<u64>();
                if values[part] < lowest || values[part] > highest {
                    violations.push(violation(
                        self.prefix(),
                        vec![operation.id],
                        format!("part {part} of {values:?} is outside [{lowest}, {highest}]"),
                    ));
                }
            }
            for (other, _, other_values) in &acked {
                if other.completed.is_some_and(|done| done < operation.invoked)
                    && other_values >= values
                {
                    violations.push(violation(
                        self.prefix(),
                        vec![other.id, operation.id],
                        format!("{values:?} is not after {other_values:?}, acknowledged before"),
                    ));
                }
            }
        }
        self.check_positions(&acked, violations);
    }

    /// With the same deltas for every put, the keys are positions.
    fn check_positions(
        &self,
        acked: &[(&'a Operation, &'a Put, Vec<u64>)],
        violations: &mut Vec<Violation>,
    ) {
        let deltas = &self.puts[0].1.sequence_deltas;
        if deltas.contains(&0)
            || self
                .puts
                .iter()
                .any(|(_, put)| put.sequence_deltas != *deltas)
        {
            return;
        }
        let mut positions: BTreeMap<u64, &Operation> = BTreeMap::new();
        for (operation, _, values) in acked {
            let position = values[0] / deltas[0];
            let multiple = values
                .iter()
                .zip(deltas)
                .all(|(value, delta)| *value == position * delta);
            if multiple {
                positions.insert(position, operation);
            } else {
                violations.push(violation(
                    self.prefix(),
                    vec![operation.id],
                    format!("{values:?} is no multiple of the deltas {deltas:?}"),
                ));
            }
        }
        let Some((&highest, last)) = positions.last_key_value() else {
            return;
        };
        let free = highest - positions.len() as u64;
        let completed = last.completed.unwrap_or(last.invoked);
        let unknown = self
            .puts
            .iter()
            .filter(|(operation, _)| {
                operation.outcome == Outcome::Unknown && operation.invoked < completed
            })
            .count() as u64;
        if free > unknown {
            violations.push(violation(
                self.prefix(),
                vec![last.id],
                format!(
                    "{free} positions below {highest} are free, but only {unknown} puts are unknown"
                ),
            ));
        }
    }

    fn check_updates(&self, history: &History, violations: &mut Vec<Violation>) {
        let total: Vec<u64> = (0..self.parts())
            .map(|part| {
                self.puts
                    .iter()
                    .filter(|(operation, _)| !matches!(operation.outcome, Outcome::Refused(_)))
                    .map(|(_, put)| put.sequence_deltas.get(part).copied().unwrap_or(0))
                    .sum()
            })
            .collect();
        let highest_acked = self
            .acked(&mut Vec::new())
            .into_iter()
            .map(|(.., values)| values)
            .max();
        let partition_key = self.puts[0].1.partition_key.as_deref();
        for subscription in &history.subscriptions {
            let updates: Vec<&SequenceUpdate> = history
                .sequence_updates
                .iter()
                .filter(|update| {
                    update.subscription == subscription.id
                        && update.prefix == self.prefix()
                        && Some(update.partition_key.as_str()) == partition_key
                })
                .collect();
            let mut last: Option<Vec<u64>> = None;
            for update in &updates {
                let message = match parse(self.prefix(), self.parts(), &update.key) {
                    None => Some(format!("update {:?} is no key of the sequence", update.key)),
                    Some(values) if last.as_ref().is_some_and(|last| values < *last) => {
                        Some(format!("update {values:?} after {last:?}"))
                    }
                    Some(values)
                        if values
                            .iter()
                            .zip(&total)
                            .any(|(value, total)| value > total) =>
                    {
                        Some(format!(
                            "update {values:?} passes the sum {total:?} of the deltas"
                        ))
                    }
                    Some(values) => {
                        last = Some(values);
                        None
                    }
                };
                if let Some(message) = message {
                    violations.push(violation(
                        self.prefix(),
                        Vec::new(),
                        format!("subscription {}: {message}", subscription.id.0),
                    ));
                }
            }
            let behind = highest_acked
                .as_ref()
                .is_some_and(|highest| last.as_ref().is_none_or(|last| last < highest));
            if subscription.ended.is_none() && !updates.is_empty() && behind {
                violations.push(violation(
                    self.prefix(),
                    Vec::new(),
                    format!(
                        "subscription {}: the last update {last:?} is before the acknowledged {highest_acked:?}",
                        subscription.id.0
                    ),
                ));
            }
        }
    }
}

fn check_reads(history: &History, sequences: &Sequences<'_>, violations: &mut Vec<Violation>) {
    let mut seen: BTreeMap<(&str, &[u8]), (&str, OperationId)> = BTreeMap::new();
    for operation in &history.operations {
        let records: &[Record] = match &operation.outcome {
            Outcome::Acked(Response::Record(record)) => std::slice::from_ref(record),
            Outcome::Acked(Response::Records(records)) => records,
            _ => continue,
        };
        for record in records {
            let Some(puts) = sequences.iter().find_map(|((prefix, _), puts)| {
                let parts = puts[0].1.sequence_deltas.len();
                parse(prefix, parts, &record.key).map(|_| puts)
            }) else {
                continue;
            };
            let prefix = puts[0].1.key.as_str();
            let mut report = |message: String| {
                violations.push(violation(prefix, vec![operation.id], message));
            };
            let all = sequences
                .iter()
                .filter(|((other, _), _)| *other == prefix)
                .flat_map(|(_, puts)| puts);
            let Some((writer, _)) = all.clone().find(|(_, put)| put.value == record.value) else {
                report(format!(
                    "{:?} at {:?} is the value of no put",
                    record.value, record.key
                ));
                continue;
            };
            match &writer.outcome {
                Outcome::Refused(_) => {
                    report(format!("the refused put of {:?} is visible", record.key))
                }
                Outcome::Acked(Response::Put { key, .. }) if *key != record.key => {
                    report(format!(
                        "the put acknowledged at {key:?} is read at {:?}",
                        record.key
                    ));
                }
                _ => {}
            }
            if let Some((other_key, other)) = seen.insert(
                (prefix, record.value.as_slice()),
                (record.key.as_str(), operation.id),
            ) && other_key != record.key
            {
                violations.push(violation(
                    prefix,
                    vec![other, operation.id],
                    format!("one put is read at {other_key:?} and at {:?}", record.key),
                ));
            }
        }
    }
}

/// The parts of `key`, if it is a key of the sequence of `prefix` with
/// `parts` parts.
fn parse(prefix: &str, parts: usize, key: &str) -> Option<Vec<u64>> {
    let rest = key.strip_prefix(prefix)?.strip_prefix('-')?;
    let values: Vec<u64> = rest
        .split('-')
        .map(|part| {
            (part.len() == 20 && part.bytes().all(|b| b.is_ascii_digit()))
                .then(|| part.parse().ok())
                .flatten()
        })
        .collect::<Option<_>>()?;
    (values.len() == parts).then_some(values)
}

fn violation(prefix: &str, operations: Vec<OperationId>, message: String) -> Violation {
    Violation {
        checker: Checker::Sequences,
        key: Some(prefix.to_owned()),
        operations,
        message,
    }
}

#[cfg(test)]
mod tests;
