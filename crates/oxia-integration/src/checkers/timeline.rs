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

//! The writes of each key, and what they allow a read to see.
//!
//! A write takes effect once, at a point of its *window*: between its invoke
//! and its completion if it was acknowledged, and between its invoke and the
//! history's `quiesced` time if its outcome is unknown, or never. A refused
//! write never takes effect. The writes of a key are its puts, its deletes,
//! the delete-ranges that cover it, and, for an ephemeral record, the end of
//! its session, which can come at any time after the put.
//!
//! From the windows alone, a write is *possibly current* at a read if it was
//! sent before the read completed and no acknowledged write certainly took
//! effect after it and before the read was sent: some order of the effects
//! makes it the last one before the read's point. The key is *definitely
//! present* if every possibly current write is a put, and *definitely
//! absent* if none is. The checkers only flag what no order explains, so
//! they never report a history that Oxia could produce; they also miss what
//! only a full search of the orders across keys and reads would find (a
//! linearizability search), which the per-key, per-read rules leave out.

use std::collections::BTreeMap;

use super::history::{
    History, Operation, OperationId, Outcome, Put, Request, Response, Time, Version,
};
use super::key_order;

/// Whether a write was acknowledged or may have taken effect.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::checkers) enum Status {
    /// It took effect, within its window.
    Acked,
    /// It took effect within its window, or never.
    Unknown,
}

/// What a write does to its key.
#[derive(Clone, Copy, Debug)]
pub(in crate::checkers) enum Effect<'a> {
    /// The state of the key before any write: absent.
    Initial,
    /// A put of a record.
    Put(&'a Put),
    /// A delete or a delete-range: absent.
    Delete,
    /// The end of the session of an ephemeral put, which deletes its record.
    SessionEnd,
}

/// One write of a key.
#[derive(Clone, Copy, Debug)]
pub(in crate::checkers) struct KeyWrite<'a> {
    pub(in crate::checkers) operation: Option<&'a Operation>,
    pub(in crate::checkers) effect: Effect<'a>,
    pub(in crate::checkers) status: Status,
    /// The earliest point of its effect.
    pub(in crate::checkers) start: Time,
    /// The latest point of its effect.
    pub(in crate::checkers) end: Time,
}

impl KeyWrite<'_> {
    fn is_initial(&self) -> bool {
        matches!(self.effect, Effect::Initial)
    }

    pub(in crate::checkers) fn is_put(&self) -> bool {
        matches!(self.effect, Effect::Put(_))
    }

    pub(in crate::checkers) fn operation_id(&self) -> Option<OperationId> {
        self.operation.map(|operation| operation.id)
    }

    /// Whether this write certainly took effect after `other`.
    fn must_follow(&self, other: &KeyWrite<'_>) -> bool {
        self.status == Status::Acked
            && !self.is_initial()
            && (other.is_initial() || self.start > other.end)
    }

    /// Whether this write can take effect after `other`.
    fn may_follow(&self, other: &KeyWrite<'_>) -> bool {
        !self.is_initial() && (other.is_initial() || self.end > other.start)
    }
}

/// When a read could see the key: between its invoke and its completion.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::checkers) struct Window {
    pub(in crate::checkers) from: Time,
    pub(in crate::checkers) to: Time,
    /// A write of the key that the window leaves out: the operation that the
    /// window is of, when it is a write itself.
    pub(in crate::checkers) excluding: Option<OperationId>,
}

impl Window {
    /// The window of an operation, which leaves the operation out.
    pub(in crate::checkers) fn of(operation: &Operation, quiesced: Time) -> Self {
        Window {
            from: operation.invoked,
            to: operation.completed.unwrap_or(quiesced),
            excluding: Some(operation.id),
        }
    }
}

/// The writes of one key.
#[derive(Debug)]
pub(in crate::checkers) struct Timeline<'a> {
    writes: Vec<KeyWrite<'a>>,
    /// The versions that reads showed for the puts, by index of the write.
    observed: BTreeMap<usize, &'a Version>,
    refused: Vec<&'a Operation>,
}

impl<'a> Timeline<'a> {
    fn new() -> Self {
        Timeline {
            writes: vec![KeyWrite {
                operation: None,
                effect: Effect::Initial,
                status: Status::Acked,
                start: Time::ZERO,
                end: Time::ZERO,
            }],
            observed: BTreeMap::new(),
            refused: Vec::new(),
        }
    }

    /// The writes, the first of which is the initial state.
    pub(in crate::checkers) fn writes(&self) -> &[KeyWrite<'a>] {
        &self.writes
    }

    /// The index of the put of `value`.
    pub(in crate::checkers) fn put_of_value(&self, value: &[u8]) -> Option<usize> {
        self.writes
            .iter()
            .position(|write| matches!(write.effect, Effect::Put(put) if put.value == value))
    }

    /// The refused put of `value`.
    pub(in crate::checkers) fn refused_put_of_value(&self, value: &[u8]) -> Option<&'a Operation> {
        self.refused
            .iter()
            .copied()
            .find(|operation| matches!(&operation.request, Request::Put(put) if put.value == value))
    }

    /// The version of the put at `index`: as acknowledged, or as a read
    /// showed it.
    pub(in crate::checkers) fn version(&self, index: usize) -> Option<&'a Version> {
        acked_version(self.writes[index].operation).or_else(|| self.observed.get(&index).copied())
    }

    /// Whether the write at `index` can be the last one before a point of
    /// `window`.
    pub(in crate::checkers) fn is_possibly_current(&self, index: usize, window: Window) -> bool {
        let write = &self.writes[index];
        if write.operation_id().is_some() && write.operation_id() == window.excluding {
            return false;
        }
        (write.is_initial() || write.start < window.to)
            && !self.included(window).any(|(other, later)| {
                other != index && later.must_follow(write) && later.end < window.from
            })
    }

    /// The indexes of the writes that can be the last one in `window`.
    pub(in crate::checkers) fn possibly_current(
        &self,
        window: Window,
    ) -> impl Iterator<Item = usize> + '_ {
        (0..self.writes.len()).filter(move |&index| self.is_possibly_current(index, window))
    }

    /// Whether the key holds a record at every point of `window`: every
    /// write that can be current there is a put.
    pub(in crate::checkers) fn is_definitely_present(&self, window: Window) -> bool {
        self.possibly_current(window)
            .all(|index| self.writes[index].is_put())
    }

    /// Whether the key holds no record at any point of `window`: no write
    /// that can be current there is a put.
    pub(in crate::checkers) fn is_definitely_absent(&self, window: Window) -> bool {
        !self
            .possibly_current(window)
            .any(|index| self.writes[index].is_put())
    }

    /// Bounds of `modifications_count + 1` of the record that the put at
    /// `target` made, if `window` sees it current: the puts that must be,
    /// and that may be, in the record since its key was last absent.
    pub(in crate::checkers) fn modifications_bounds(
        &self,
        target: usize,
        window: Window,
    ) -> (usize, usize) {
        let put = &self.writes[target];
        let surely_before = |other: &KeyWrite<'_>| {
            other.status == Status::Acked
                && !other.is_initial()
                && (other.end < put.start || other.end < window.from)
        };
        let can_be_before = |other: &KeyWrite<'_>| other.start < put.end && other.start < window.to;
        let removes = || {
            self.writes
                .iter()
                .filter(|write| !write.is_put() && !write.is_initial())
        };
        let others = || {
            self.writes
                .iter()
                .enumerate()
                .filter(move |&(index, write)| index != target && write.is_put())
                .map(|(_, write)| write)
        };
        let must = others()
            .filter(|other| {
                surely_before(other)
                    && !removes().any(|remove| remove.may_follow(other) && can_be_before(remove))
            })
            .count();
        let may = others()
            .filter(|other| {
                can_be_before(other)
                    && !removes().any(|remove| remove.must_follow(other) && surely_before(remove))
            })
            .count();
        (1 + must, 1 + may)
    }

    fn included(&self, window: Window) -> impl Iterator<Item = (usize, &KeyWrite<'a>)> {
        self.writes.iter().enumerate().filter(move |(_, write)| {
            write.operation_id().is_none() || write.operation_id() != window.excluding
        })
    }
}

/// Whether a scenario's ephemeral records count as removable at any time,
/// which every checker but the sessions one wants.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::checkers) enum SessionEnds {
    /// An ephemeral record can be removed at any time after its put.
    Anytime,
    /// Leave the ends of the sessions out: the sessions checker bounds them.
    Ignored,
}

/// The timelines of every key that a write named.
#[derive(Debug)]
pub(in crate::checkers) struct Timelines<'a> {
    keys: BTreeMap<&'a str, Timeline<'a>>,
    /// The prefixes of the sequences, whose keys the server assigns.
    sequence_prefixes: Vec<&'a str>,
}

impl<'a> Timelines<'a> {
    pub(in crate::checkers) fn new(history: &'a History, session_ends: SessionEnds) -> Self {
        let mut keys: BTreeMap<&'a str, Timeline<'a>> = BTreeMap::new();
        let mut sequence_prefixes = Vec::new();
        for operation in &history.operations {
            let key = match &operation.request {
                Request::Put(put) if !put.sequence_deltas.is_empty() => {
                    sequence_prefixes.push(put.key.as_str());
                    continue;
                }
                Request::Put(put) => put.key.as_str(),
                Request::Delete { key, .. } => key.as_str(),
                _ => continue,
            };
            let timeline = keys.entry(key).or_insert_with(Timeline::new);
            let Some(write) = key_write(operation, history.quiesced) else {
                timeline.refused.push(operation);
                continue;
            };
            timeline.writes.push(write);
            if let (Request::Put(put), SessionEnds::Anytime) = (&operation.request, session_ends)
                && put.session.is_some()
            {
                timeline.writes.push(KeyWrite {
                    operation: Some(operation),
                    effect: Effect::SessionEnd,
                    status: Status::Unknown,
                    start: operation.invoked,
                    end: Time::MAX,
                });
            }
        }
        for operation in &history.operations {
            if let Request::DeleteRange { min, max } = &operation.request
                && let Some(write) = key_write(operation, history.quiesced)
            {
                for (key, timeline) in &mut keys {
                    if key_order::in_range(key, min, max) {
                        timeline.writes.push(write);
                    }
                }
            }
        }
        let mut timelines = Timelines {
            keys,
            sequence_prefixes,
        };
        // A sequence's keys have puts that the timelines can't place: leave them
        // to the sequences checker rather than call them absent
        let sequence_keys: Vec<&'a str> = timelines
            .keys
            .keys()
            .copied()
            .filter(|key| timelines.is_sequence_key(key))
            .collect();
        for key in sequence_keys {
            timelines.keys.remove(key);
        }
        timelines.observe(history);
        timelines
    }

    /// The timeline of `key`, if a write named it.
    pub(in crate::checkers) fn timeline(&self, key: &str) -> Option<&Timeline<'a>> {
        self.keys.get(key)
    }

    /// The keys that a write named, with their timelines, in Oxia's order.
    pub(in crate::checkers) fn keys(&self) -> Vec<(&'a str, &Timeline<'a>)> {
        let mut keys: Vec<_> = self
            .keys
            .iter()
            .map(|(key, timeline)| (*key, timeline))
            .collect();
        keys.sort_by(|left, right| key_order::compare(left.0, right.0));
        keys
    }

    /// Whether the server can have assigned `key` to a put in a sequence.
    pub(in crate::checkers) fn is_sequence_key(&self, key: &str) -> bool {
        self.sequence_prefixes.iter().any(|prefix| {
            key.strip_prefix(prefix)
                .is_some_and(|rest| rest.starts_with('-'))
        })
    }

    fn observe(&mut self, history: &'a History) {
        for operation in &history.operations {
            let records = match &operation.outcome {
                Outcome::Acked(Response::Record(record)) => std::slice::from_ref(record),
                Outcome::Acked(Response::Records(records)) => records.as_slice(),
                _ => continue,
            };
            for record in records {
                if let Some(timeline) = self.keys.get_mut(record.key.as_str())
                    && let Some(index) = timeline.put_of_value(&record.value)
                {
                    timeline.observed.entry(index).or_insert(&record.version);
                }
            }
        }
    }
}

/// The write that an operation makes, or `None` if it was refused.
fn key_write(operation: &Operation, quiesced: Time) -> Option<KeyWrite<'_>> {
    let effect = match &operation.request {
        Request::Put(put) => Effect::Put(put),
        _ => Effect::Delete,
    };
    let (status, end) = match &operation.outcome {
        Outcome::Refused(_) => return None,
        Outcome::Acked(_) => (Status::Acked, operation.completed.unwrap_or(quiesced)),
        Outcome::Unknown => (Status::Unknown, quiesced.max(operation.invoked)),
    };
    Some(KeyWrite {
        operation: Some(operation),
        effect,
        status,
        start: operation.invoked,
        end,
    })
}

/// The version that an acknowledged put returned.
pub(in crate::checkers) fn acked_version(operation: Option<&Operation>) -> Option<&Version> {
    match operation.map(|operation| &operation.outcome) {
        Some(Outcome::Acked(Response::Put { version, .. })) => Some(version),
        _ => None,
    }
}

#[cfg(test)]
mod tests;
