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

//! The expiry of the sessions of a term: one worker for all of them.

use std::future::pending;
use std::rc::Rc;
use std::time::Instant;

use oxia_async::CancellationToken;

use super::session::Session;
use super::sessions::State;

/// The sessions that the expiry deletes in one write, as Go's `expiryBatchSize`.
const EXPIRY_BATCH_SIZE: usize = 128;

/// Expires the sessions of `state` that are due, until `ctx` is cancelled: from then on it deletes
/// nothing more, and ends once the write in flight, if any, is answered.
pub(super) async fn expire_sessions(ctx: CancellationToken, state: Rc<State>) {
    loop {
        let next_deadline = state.live.borrow().next_deadline();
        tokio::select! {
            biased;
            () = ctx.cancelled() => return,
            () = until(next_deadline) => {}
            // Its deadline may be the earliest
            () = state.started.notified() => continue,
        }
        // In batches, one at a time, as Go's `expireSessions`
        let due = state.live.borrow_mut().collect_due_sessions(Instant::now());
        for batch in due.chunks(EXPIRY_BATCH_SIZE) {
            if ctx.is_cancelled() {
                return;
            }
            state.expire(&ctx, batch, Instant::now()).await;
        }
    }
}

impl State {
    /// Deletes the sessions of `batch`, which were due, but for those that got a keep-alive before
    /// `now`, while the batches before were in flight. If the write fails, they are forgotten all
    /// the same, as with Go's: their records are left to the next leader, which restores them. That is no error
    /// as the term ends, and cancels `ctx`, though Go logs it as one.
    async fn expire(&self, ctx: &CancellationToken, batch: &[Rc<Session>], now: Instant) {
        let expired = self.live.borrow_mut().requeue_refreshed(batch, now);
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
        if let Err(error) = self.records.delete(&ids).await {
            let count = ids.len();
            if ctx.is_cancelled() {
                tracing::warn!(%error, count, "Left the expired sessions to the next leader");
            } else {
                tracing::error!(%error, count, "Failed to delete expired sessions");
            }
        }
        let mut live = self.live.borrow_mut();
        for id in ids {
            live.remove_session(id);
            live.metrics.expired.inc();
        }
    }
}

/// Waits until `instant`, for ever if there is none.
async fn until(instant: Option<Instant>) {
    match instant {
        Some(instant) => oxia_rt::sleep_until(instant).await,
        None => pending().await,
    }
}

#[cfg(test)]
#[path = "../../../test/state/leader/session/expiry.rs"]
mod tests;
