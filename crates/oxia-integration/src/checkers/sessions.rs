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

//! Sessions and their ephemeral records (chaos `ephemeral`).
//!
//! Oxia's contract, from Go's session manager: a leader expires a session
//! one timeout after the last keep-alive it received, and a new leader
//! starts the timeout again for every session, since keep-alives aren't
//! logged. The expiry, like a close, deletes the session's records with a
//! write that commits once the shard has a leader and a quorum (oxia#2204).
//!
//! # Rules
//!
//! - **Never early.** A session is alive at time `t` if a keep-alive (or its
//!   creation) was acknowledged after being sent at or after `t`, or was sent
//!   less than a timeout before `t` with no close sent before `t`: the shard
//!   received it after it was sent, and expires the session a timeout later
//!   at the soonest. While alive, its records stay: a get finds a key absent
//!   only if a write other than the session's end can have removed it, and a
//!   keep-alive or an ephemeral put isn't refused with
//!   `SessionDoesNotExist`.
//! - **Gone after a close.** No read sent after an acknowledged close sees a
//!   record of the session.
//! - **Gone after the owner dies** (oxia#2204), once a client is killed or
//!   stops its keep-alives. The last keep-alive arrived by its
//!   acknowledgement, or by its send plus the message delay bound; the
//!   timeout runs from there, and starts again at every leader change of the
//!   session's shard that comes before the expiry can have committed; the
//!   expiry then commits once the shard can commit (after every window when
//!   it couldn't), within the commit bound. No read sent after that sees a
//!   record of the session.
//! - An ephemeral put is acknowledged only on a session that was created.
//!
//! # What it allows and misses
//!
//! An unknown keep-alive may have arrived, so it only pushes the expiry
//! later; an unknown close may have closed the session at any time after it
//! was sent. A record missing from a list or a scan isn't checked here (only
//! gets), and a session of unknown shard counts the events of every shard.

use std::time::Duration;

use super::history::{
    ClusterEvent, History, Operation, OperationId, Outcome, Record, Refusal, Request, Response,
    SessionId, ShardId, Time,
};
use super::timeline::{Effect, SessionEnds, Timelines, Window};
use super::violation::{Checker, Violation};

/// Checks the sessions and their ephemeral records.
#[must_use]
pub fn check(history: &History) -> Vec<Violation> {
    let sessions: Vec<Session<'_>> = history
        .operations
        .iter()
        .filter_map(|operation| Session::new(history, operation))
        .collect();
    let timelines = Timelines::new(history, SessionEnds::Ignored);
    let mut violations = Vec::new();
    for operation in &history.operations {
        check_operation(history, &sessions, &timelines, operation, &mut violations);
    }
    violations
}

fn check_operation(
    history: &History,
    sessions: &[Session<'_>],
    timelines: &Timelines<'_>,
    operation: &Operation,
    violations: &mut Vec<Violation>,
) {
    let session_of = |id: SessionId| sessions.iter().find(|session| session.id == id);
    let mut violation = |key: Option<&str>, message: String| {
        violations.push(Violation {
            checker: Checker::Sessions,
            key: key.map(str::to_owned),
            operations: vec![operation.id],
            message,
        });
    };
    let completed = operation.completed.unwrap_or(history.quiesced);
    match (&operation.request, &operation.outcome) {
        (Request::Put(put), Outcome::Acked(_)) => {
            if let Some(id) = put.session
                && session_of(id).is_none()
            {
                violation(
                    Some(&put.key),
                    format!("an ephemeral put on session {}, never created", id.0),
                );
            }
        }
        (Request::Put(put), Outcome::Refused(Refusal::SessionDoesNotExist)) => {
            if let Some(proof) = put
                .session
                .and_then(session_of)
                .and_then(|session| session.alive_at(completed))
            {
                violation(
                    Some(&put.key),
                    format!(
                        "refused for a session that operation {} shows alive",
                        proof.0
                    ),
                );
            }
        }
        (Request::KeepAlive { session }, Outcome::Refused(Refusal::SessionDoesNotExist)) => {
            if let Some(proof) =
                session_of(*session).and_then(|session| session.alive_at(completed))
            {
                violation(
                    None,
                    format!(
                        "session {} refused while operation {} shows it alive",
                        session.0, proof.0
                    ),
                );
            }
        }
        (Request::Get(get), Outcome::Refused(Refusal::KeyNotFound)) if get.index.is_none() => {
            let Some(timeline) = timelines.timeline(&get.key) else {
                return;
            };
            let window = Window::of(operation, history.quiesced);
            let mut current = timeline.possibly_current(window).peekable();
            let mut proofs = Vec::new();
            let all_alive = current.peek().is_some()
                && current.all(|index| match timeline.writes()[index].effect {
                    Effect::Put(put) => put
                        .session
                        .and_then(session_of)
                        .and_then(|session| session.alive_at(completed))
                        .map(|proof| proofs.push(proof))
                        .is_some(),
                    _ => false,
                });
            if all_alive {
                let proofs: Vec<String> = proofs.iter().map(|proof| proof.0.to_string()).collect();
                violation(
                    Some(&get.key),
                    format!(
                        "the record is gone while its session is alive (operations {})",
                        proofs.join(", ")
                    ),
                );
            }
        }
        (_, Outcome::Acked(response)) => {
            let records = match response {
                Response::Record(record) => std::slice::from_ref(record),
                Response::Records(records) => records.as_slice(),
                _ => return,
            };
            for record in records {
                if let Some(message) = check_gone(sessions, record, operation.invoked) {
                    violation(Some(&record.key), message);
                }
            }
        }
        _ => {}
    }
}

/// What is wrong with a read sent at `invoked` that saw `record`, if its
/// session had ended by then.
fn check_gone(sessions: &[Session<'_>], record: &Record, invoked: Time) -> Option<String> {
    let session = sessions
        .iter()
        .find(|session| Some(session.id) == record.version.session_id)?;
    if let Some(closed) = session.closed()
        && closed < invoked
    {
        return Some(format!("session {} was closed at {closed}", session.id.0));
    }
    let deadline = session.expired_by()?;
    (deadline < invoked).then(|| {
        format!(
            "session {} expired by {deadline}: its owner died at {}",
            session.id.0,
            session
                .died
                .map(|died| died.to_string())
                .unwrap_or_default()
        )
    })
}

/// A session that a client created.
#[derive(Debug)]
struct Session<'a> {
    id: SessionId,
    shard: Option<ShardId>,
    timeout: Duration,
    history: &'a History,
    /// The creation and the keep-alives that weren't refused.
    keep_alives: Vec<&'a Operation>,
    /// When the owner died or stopped its keep-alives.
    died: Option<Time>,
}

impl<'a> Session<'a> {
    fn new(history: &'a History, creation: &'a Operation) -> Option<Self> {
        let (Request::CreateSession { timeout }, Outcome::Acked(Response::Session(id))) =
            (&creation.request, &creation.outcome)
        else {
            return None;
        };
        let keep_alives = history
            .operations
            .iter()
            .filter(|operation| {
                operation.id == creation.id
                    || (matches!(operation.request, Request::KeepAlive { session } if session == *id)
                        && !matches!(operation.outcome, Outcome::Refused(_)))
            })
            .collect();
        let died = history
            .cluster
            .iter()
            .filter_map(|event| match event {
                ClusterEvent::ClientKilled { client, time } if *client == creation.client => {
                    Some(*time)
                }
                ClusterEvent::KeepAlivesStopped { session, time } if session == id => Some(*time),
                _ => None,
            })
            .min();
        Some(Session {
            id: *id,
            shard: creation.shard,
            timeout: *timeout,
            history,
            keep_alives,
            died,
        })
    }

    /// An acknowledged keep-alive that shows the session alive at `time`.
    fn alive_at(&self, time: Time) -> Option<OperationId> {
        let close_sent = self.closes().any(|close| close.invoked < time);
        self.keep_alives
            .iter()
            .filter(|keep_alive| matches!(keep_alive.outcome, Outcome::Acked(_)))
            .find(|keep_alive| {
                keep_alive.invoked >= time
                    || (!close_sent && keep_alive.invoked.saturating_add(self.timeout) > time)
            })
            .map(|keep_alive| keep_alive.id)
    }

    fn closes(&self) -> impl Iterator<Item = &'a Operation> + '_ {
        self.history.operations.iter().filter(move |operation| {
            matches!(operation.request, Request::CloseSession { session } if session == self.id)
                && !matches!(operation.outcome, Outcome::Refused(_))
        })
    }

    /// When the first acknowledged close completed.
    fn closed(&self) -> Option<Time> {
        self.closes()
            .filter(|close| matches!(close.outcome, Outcome::Acked(_)))
            .filter_map(|close| close.completed)
            .min()
    }

    /// The time by which the session's records are gone, once its owner died.
    fn expired_by(&self) -> Option<Time> {
        let died = self.died?;
        let bounds = self.history.bounds;
        let received = self
            .keep_alives
            .iter()
            .filter(|keep_alive| keep_alive.invoked <= died)
            .map(|keep_alive| {
                let arrived = keep_alive.invoked.saturating_add(bounds.message_delay);
                match (&keep_alive.outcome, keep_alive.completed) {
                    (Outcome::Acked(_), Some(completed)) => arrived.min(completed),
                    _ => arrived,
                }
            })
            .max()?;
        let mut timer = received.saturating_add(self.timeout);
        loop {
            let horizon = self.committed_by(timer);
            let restarted = self
                .leader_changes()
                .filter(|&change| change > received && change <= horizon)
                .map(|change| change.saturating_add(self.timeout))
                .fold(timer, Time::max);
            if restarted == timer {
                return Some(horizon);
            }
            timer = restarted;
        }
    }

    fn is_own_shard(&self, shard: ShardId) -> bool {
        self.shard.is_none_or(|own| own == shard)
    }

    fn leader_changes(&self) -> impl Iterator<Item = Time> + '_ {
        self.history.cluster.iter().filter_map(|event| match event {
            ClusterEvent::LeaderChange { shard, time, .. } if self.is_own_shard(*shard) => {
                Some(*time)
            }
            _ => None,
        })
    }

    /// When a write sent at `time` has committed at the latest: it waits for
    /// every window when the shard couldn't commit that holds it, or that
    /// starts before it is done, then takes the commit bound.
    fn committed_by(&self, time: Time) -> Time {
        let commit = self.history.bounds.commit;
        let mut start = time;
        while let Some(end) = self.history.cluster.iter().find_map(|event| match event {
            ClusterEvent::Unavailable { shard, from, to }
                if self.is_own_shard(*shard)
                    && *from < start.saturating_add(commit)
                    && start < *to =>
            {
                Some(*to)
            }
            _ => None,
        }) {
            start = end;
        }
        start.saturating_add(commit)
    }
}

#[cfg(test)]
mod tests;
