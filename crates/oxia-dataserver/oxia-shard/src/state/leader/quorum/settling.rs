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

//! What waits for the disk, for a quorum: it makes the entries durable, or drops them.

use std::cell::RefCell;
use std::future::ready;
use std::mem;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;

use fanwal::Append;
use oxia_async::{CancellationToken, Resolver};
use roble::Fs;
use tokio::sync::{Semaphore, mpsc};

use super::quorum::State;
use crate::Shard;
use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::state::apply_committed::PendingWrite;

/// What is on its way to the disk, in the order of the log.
pub(super) enum InFlight {
    /// The entry of a write.
    Entry { append: Append, write: PendingWrite },
    /// Who waits for those before it to be settled. The answer is the offset of the last durable one. It
    /// is a place in the order of the appends, and asks the worker for nothing.
    Mark(Resolver<i64>),
}

/// The worker of a [`Quorum`](super::Quorum), which waits for its appends, in their order. An entry that
/// is durable is the vote of the leader, and its write goes to what applies it. At the end of the term,
/// it has the log settled.
///
/// It has the writes in flight, which go with it if it panics: whoever waits for them hears so at once.
pub(super) struct Settling<F: Fs + 'static, R: ReplicationProvider + 'static> {
    /// Its context, which ends with the term.
    pub(super) ctx: CancellationToken,
    pub(super) shard: Shard<F, R>,
    /// The state of the quorum, which it never borrows across an await.
    pub(super) state: Rc<RefCell<State>>,
    /// The room for the writes, which it closes with the term.
    pub(super) room: Arc<Semaphore>,
    pub(super) in_flight: mpsc::UnboundedReceiver<InFlight>,
    /// The oldest in flight, once it is taken out to wait for it.
    pub(super) oldest: Option<InFlight>,
    /// The entry that the log failed to append last, until it appends another.
    pub(super) failed_offset: Option<i64>,
    /// Where the writes go once they are durable: the worker that applies them finishes them.
    pub(super) to_apply: mpsc::UnboundedSender<PendingWrite>,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Settling<F, R> {
    /// Waits for the appends until the context is cancelled. The term then ends, and the log is
    /// settled once every entry in flight is durable, or dropped.
    pub(super) async fn settle_appends(mut self) {
        let ctx = self.ctx.clone();
        let mut cancelled = pin!(ctx.cancelled());
        let mut has_durable = false;
        loop {
            tokio::select! {
                biased;
                () = &mut cancelled => break,
                Some((oldest, appended)) = next_settled(&mut self.in_flight, &mut self.oldest) => {
                    self.on_settled(oldest, appended);
                    has_durable = true;
                }
                // Last: those that are durable together count once
                () = ready(()), if has_durable => {
                    self.state.borrow_mut().count();
                    has_durable = false;
                }
            }
        }
        // The writes that wait for room are in no log: the clients hear that the shard doesn't lead
        self.room.close();
        let downstreams = {
            let mut state = self.state.borrow_mut();
            state.waiting.clear();
            mem::take(&mut state.downstreams)
        };
        for downstream in downstreams.into_values() {
            downstream.close().await;
        }
        self.in_flight.close();
        while let Some((oldest, appended)) =
            next_settled(&mut self.in_flight, &mut self.oldest).await
        {
            self.on_settled(oldest, appended);
        }
        // The members say nothing more: this is all that they hold
        let mut state = self.state.borrow_mut();
        state.count();
        state.settled_commit = state.commit.take();
    }

    /// A durable entry is a vote of the leader. The worker that applies has its write before it is
    /// committed.
    fn on_settled(&mut self, settled: InFlight, appended: Result<(), fanwal::Error>) {
        let mut state = self.state.borrow_mut();
        let write = match settled {
            InFlight::Entry { write, .. } => write,
            InFlight::Mark(reached) => return reached.resolve(state.votes.durable_offset()),
        };
        let offset = write.offset;
        let Err(error) = appended else {
            self.failed_offset = None;
            state.votes.durable(offset);
            // Dropped if the worker that applies has ended
            let _ = self.to_apply.send(write);
            return;
        };
        let latency = &self.shard.inner.write_latency;
        // The log drops the entries appended after it too, and takes the next one at the
        // same offset
        if self.failed_offset.is_some_and(|failed| offset > failed) {
            return write.finish(latency, Err(ShardError::LogRewound));
        }
        self.failed_offset = Some(offset);
        tracing::warn!(
            namespace = self.shard.inner.namespace,
            shard = self.shard.inner.id,
            offset,
            %error,
            "Failed to append an entry: dropping the entries after it"
        );
        write.finish(latency, Err(error.into()));
    }
}

/// Waits until the oldest in flight is settled: the log has made its entry durable, or dropped it, as
/// it returns too. The appends resolve in their order. Dropped while it waits, it leaves the oldest
/// in its place. None once nothing more comes.
async fn next_settled(
    in_flight: &mut mpsc::UnboundedReceiver<InFlight>,
    oldest: &mut Option<InFlight>,
) -> Option<(InFlight, Result<(), fanwal::Error>)> {
    if oldest.is_none() {
        *oldest = in_flight.recv().await;
    }
    let appended = match oldest.as_mut()? {
        InFlight::Entry { append, .. } => append.await.map(drop),
        InFlight::Mark(_) => Ok(()),
    };
    oldest.take().map(|oldest| (oldest, appended))
}

#[cfg(test)]
#[path = "../../../test/state/leader/quorum/settling.rs"]
mod tests;
