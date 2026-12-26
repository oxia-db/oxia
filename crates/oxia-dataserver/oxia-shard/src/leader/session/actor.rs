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

//! The actor of the sessions of a term: their loop, which alone changes them.

use std::collections::VecDeque;
use std::future::pending;
use std::rc::Rc;
use std::time::Instant;

use oxia_async::{CancellationToken, Resolver};
use oxia_db::session_key;
use oxia_proto::io::oxia::proto::v1::{DeleteRequest, WriteRequest};
use oxia_proto::proto::SessionMetadata;
use tokio::sync::mpsc;

use super::live::LiveSessions;
use super::session::Session;
use crate::error::ShardError;
use crate::leader::quorum::Proposal;
use crate::shard::Committed;
use crate::{Promise, ShardWriter};

/// The sessions that the expiry deletes in one write, as Go's `expiryBatchSize`.
const EXPIRY_BATCH_SIZE: usize = 128;

/// What gives a client the answer to its call. Dropped without one, it says that the term ended.
pub(super) type Answer<T> = Resolver<Result<T, ShardError>>;

/// A call of a client, which may be gone before it is answered: the actor goes on with it all the
/// same.
pub(super) enum Call {
    Create(Creation),
    /// Closes the session `session_id`.
    Close {
        session_id: i64,
        client: Answer<()>,
    },
}

/// The creation of a session, whose timeout is valid.
pub(super) struct Creation {
    pub(super) timeout_ms: u32,
    /// The identity of the client.
    pub(super) identity: Box<[u8]>,
    /// The answer is the id of the session.
    pub(super) client: Answer<i64>,
}

/// The sessions of a term, which one task has: it waits for one thing at a time, and handles it on
/// its own fields.
///
/// A creation, a close and an expiry are each a write to the quorum, and what comes [then](Then),
/// once it is answered. The loop goes on meanwhile, so several are in flight at once. Their entries
/// are applied in their order: it waits for the answer of the oldest alone.
///
/// The sessions that are due are deleted in batches, one at a time, as by Go's `expireSessions`.
/// Each batch is checked again right before it is written, as a client may have kept its session
/// alive while the one before was in flight.
pub(super) struct Actor<W> {
    shard: i64,
    quorum: Rc<W>,
    /// The context of the loop, which ends with the term.
    ctx: CancellationToken,
    calls: mpsc::UnboundedReceiver<Call>,
    live: LiveSessions,
    /// The writes that the quorum didn't answer yet, in their order.
    in_flight: VecDeque<InFlight>,
    /// The sessions that were due when the loop last looked, and that wait for their batch.
    due: VecDeque<Rc<Session>>,
    /// Whether a batch is in flight.
    is_expiring: bool,
}

/// A write that the quorum took.
struct InFlight {
    written: Promise<Committed>,
    then: Then,
}

/// What comes after a write, once it is answered.
enum Then {
    /// The session is live, and the client hears its id.
    Create(Creation),
    /// The client hears that its session is closed.
    Close { client: Answer<()> },
    /// The sessions `ids` have expired.
    Expire { ids: Vec<i64> },
}

impl<W: ShardWriter<Request = Proposal, Response = Committed>> Actor<W> {
    /// The actor of the sessions of `shard`, which are `live` as the term begins. It writes to
    /// `quorum`, and takes the `calls` until `ctx` is cancelled.
    pub(super) fn new(
        shard: i64,
        quorum: Rc<W>,
        ctx: CancellationToken,
        calls: mpsc::UnboundedReceiver<Call>,
        live: LiveSessions,
    ) -> Self {
        Actor {
            shard,
            quorum,
            ctx,
            calls,
            live,
            in_flight: VecDeque::new(),
            due: VecDeque::new(),
            is_expiring: false,
        }
    }

    /// The loop, until the context is cancelled. From then on it writes nothing more, and ends once
    /// what is in flight is answered.
    pub(super) async fn run(mut self) {
        loop {
            let next_expiry = self.next_expiry();
            tokio::select! {
                biased;
                () = self.ctx.cancelled() => break,
                Some((then, answer)) = answered(&mut self.in_flight) => {
                    self.on_answer(then, answer);
                }
                () = until(next_expiry) => self.expire(Instant::now()).await,
                // Last, as the clients can make many at once
                Some(call) = self.calls.recv() => self.on_call(call).await,
            }
        }
        // The clients that wait hear that the term ended, and so do those that come
        self.calls.close();
        while self.calls.try_recv().is_ok() {}
        // The quorum and the replica of the leader say what became of these as they end
        while let Some((then, answer)) = answered(&mut self.in_flight).await {
            self.on_answer(then, answer);
        }
    }

    async fn on_call(&mut self, call: Call) {
        match call {
            Call::Create(creation) => {
                let proposal = Proposal::CreateSession(SessionMetadata {
                    timeout_ms: creation.timeout_ms,
                    identity: creation.identity.to_vec(),
                    ..SessionMetadata::default()
                });
                self.write(proposal, Then::Create(creation)).await;
            }
            Call::Close { session_id, client } => match self.live.close_session(session_id) {
                Ok(()) => {
                    let deletion = self.delete_sessions(&[session_id]);
                    self.write(deletion, Then::Close { client }).await;
                }
                Err(error) => client.resolve(Err(error)),
            },
        }
    }

    /// Has the quorum take `proposal`, which waits for nothing but room there. What comes `then`
    /// waits for the answer, unless the quorum refuses it.
    async fn write(&mut self, proposal: Proposal, then: Then) {
        match self.quorum.write(proposal).await {
            Ok(written) => self.in_flight.push_back(InFlight { written, then }),
            Err(error) => self.on_answer(then, Err(error)),
        }
    }

    /// The write that deletes the keys of the sessions `ids`, as Go's `deleteSessions`, and with
    /// them their ephemeral records. The key of a session already deleted is deleted again: the
    /// expiry and the close of a session can both do it.
    fn delete_sessions(&self, ids: &[i64]) -> Proposal {
        let deletes = ids.iter().map(|&id| {
            let mut key = Vec::new();
            session_key(id, &mut key);
            DeleteRequest {
                key,
                ..DeleteRequest::default()
            }
        });
        Proposal::Write(WriteRequest {
            shard: Some(self.shard),
            deletes: deletes.collect(),
            ..WriteRequest::default()
        })
    }

    /// Does what comes `then`, after the write that ended with `answer`.
    fn on_answer(&mut self, then: Then, answer: Result<Committed, ShardError>) {
        match then {
            Then::Create(Creation {
                timeout_ms,
                identity,
                client,
            }) => {
                let created = answer.map(|committed| {
                    let id = committed.offset;
                    let now = Instant::now();
                    self.live.start_session(id, timeout_ms, &identity, now);
                    self.live.metrics.created.inc();
                    id
                });
                client.resolve(created);
            }
            Then::Close { client } => {
                if answer.is_ok() {
                    self.live.metrics.closed.inc();
                }
                client.resolve(answer.map(drop));
            }
            Then::Expire { ids } => {
                self.is_expiring = false;
                if let Err(error) = answer {
                    tracing::error!(%error, count = ids.len(), "Failed to delete expired sessions");
                }
                for id in ids {
                    self.live.remove_session(id);
                    self.live.metrics.expired.inc();
                }
            }
        }
    }

    /// When the next batch goes, if one is to come: at once if some of the sessions that were due
    /// are left, and never while another is in flight.
    fn next_expiry(&self) -> Option<Instant> {
        if self.is_expiring {
            None
        } else if self.due.is_empty() {
            self.live.next_deadline()
        } else {
            Some(Instant::now())
        }
    }

    /// Deletes the next batch of the sessions that are due, at `now`.
    async fn expire(&mut self, now: Instant) {
        if self.due.is_empty() {
            self.due = self.live.collect_due_sessions(now).into();
        }
        let size = self.due.len().min(EXPIRY_BATCH_SIZE);
        let batch: Vec<_> = self.due.drain(..size).collect();
        let expired = self.live.requeue_refreshed(&batch, now);
        if expired.is_empty() {
            return;
        }
        for session in &expired {
            tracing::warn!(
                session_id = session.id,
                client_identity = %session.client_identity.escape_ascii(),
                "Session expired"
            );
        }
        let ids: Vec<_> = expired.iter().map(|session| session.id).collect();
        let deletion = self.delete_sessions(&ids);
        self.is_expiring = true;
        self.write(deletion, Then::Expire { ids }).await;
    }
}

/// The answer of the oldest write that is `in_flight`, and what comes then. None if none is. One
/// that failed while the older ones wait for their majority is told after them.
async fn answered(
    in_flight: &mut VecDeque<InFlight>,
) -> Option<(Then, Result<Committed, ShardError>)> {
    let answer = (&mut in_flight.front_mut()?.written).await;
    let oldest = in_flight.pop_front();
    oldest.map(|InFlight { then, .. }| (then, answer))
}

/// Waits until `instant`, for ever if there is none.
async fn until(instant: Option<Instant>) {
    match instant {
        Some(instant) => oxia_rt::sleep_until(instant).await,
        None => pending().await,
    }
}

#[cfg(test)]
#[path = "../../test/leader/session/actor.rs"]
mod tests;
