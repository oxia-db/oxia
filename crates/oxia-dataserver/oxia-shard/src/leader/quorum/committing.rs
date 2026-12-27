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

//! What comes later for the entries of a quorum: the disk makes them durable, or drops them, the
//! followers acknowledge them, and a majority commits them.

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
use super::votes::Ack;
use crate::error::ShardError;
use crate::log::Log;
use crate::replica::Answer;
use crate::shard::ShardEnv;

/// What is on its way to the disk, in the order of the log.
pub(super) enum InFlight {
    /// An entry, and who waits for it to be applied.
    Entry { append: Append, answer: Answer },
    /// Who waits for those before it to be settled. The answer is the offset of the last durable one.
    Mark(Resolver<i64>),
}

/// The task of a [`Quorum`](super::Quorum), which counts the votes: of the leader, for each entry
/// that is durable, whose answer then goes to the replica, and of the followers, as their acks come.
/// It commits an entry once a majority holds it, and gives the log back at the end of the term.
pub(super) struct Committing<F: Fs, R> {
    /// Its context, which ends with the term.
    pub(super) ctx: CancellationToken,
    pub(super) env: Rc<ShardEnv<F, R>>,
    /// The state of the quorum, which it never borrows across an await.
    pub(super) state: Rc<RefCell<State>>,
    /// The room for the writes, which it closes with the term.
    pub(super) room: Arc<Semaphore>,
    pub(super) in_flight: mpsc::UnboundedReceiver<InFlight>,
    /// The oldest in flight, once it is taken out to wait for it.
    pub(super) oldest: Option<InFlight>,
    /// The entry that the log failed to append last, until it appends another.
    pub(super) failed_offset: Option<i64>,
    /// Where the answers of the durable entries go: the replica gives them, as it applies these.
    pub(super) to_apply: mpsc::UnboundedSender<Answer>,
    pub(super) acks: mpsc::UnboundedReceiver<Ack>,
    /// Where the log goes at the end.
    pub(super) give_back: Resolver<Log>,
}

impl<F: Fs + 'static, R: 'static> Committing<F, R> {
    /// Counts until the context is cancelled. The term then ends, and the log goes back once every
    /// entry in flight is durable, or dropped.
    pub(super) async fn run_event_loop(mut self) {
        let ctx = self.ctx.clone();
        let mut cancelled = pin!(ctx.cancelled());
        let mut has_new_votes = false;
        loop {
            tokio::select! {
                biased;
                () = &mut cancelled => break,
                Some((oldest, appended)) = next_settled(&mut self.in_flight, &mut self.oldest) => {
                    self.on_settled(oldest, appended);
                    has_new_votes = true;
                }
                Some(ack) = self.acks.recv() => {
                    self.on_ack(&ack);
                    has_new_votes = true;
                }
                // Last: those that came together count once
                () = ready(()), if has_new_votes => {
                    self.state.borrow_mut().count();
                    has_new_votes = false;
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
        while let Ok(ack) = self.acks.try_recv() {
            self.on_ack(&ack);
        }
        let mut state = self.state.borrow_mut();
        state.count();
        if let Some(log) = state.log.take() {
            self.give_back.resolve(log);
        }
    }

    fn on_ack(&mut self, ack: &Ack) {
        self.state.borrow_mut().votes.take(ack);
    }

    /// A durable entry is a vote of the leader. The replica has its answer before it is committed.
    fn on_settled(&mut self, settled: InFlight, appended: Result<(), fanwal::Error>) {
        let mut state = self.state.borrow_mut();
        let answer = match settled {
            InFlight::Entry { answer, .. } => answer,
            InFlight::Mark(reached) => return reached.resolve(state.votes.durable_offset()),
        };
        let offset = answer.offset;
        let Err(error) = appended else {
            self.failed_offset = None;
            state.votes.durable(offset);
            // The replica has ended if nothing takes it: it is dropped, and says that the entry
            // wasn't applied
            let _ = self.to_apply.send(answer);
            return;
        };
        // The log drops the entries appended after it too, and takes the next one at the
        // same offset
        if self.failed_offset.is_some_and(|failed| offset > failed) {
            return answer.give(&self.env, Err(ShardError::Rewound));
        }
        self.failed_offset = Some(offset);
        tracing::warn!(
            namespace = self.env.namespace,
            shard = self.env.shard,
            offset,
            %error,
            "Failed to append an entry: dropping the entries after it"
        );
        answer.give(&self.env, Err(error.into()));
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
#[path = "../../test/leader/quorum/committing.rs"]
mod tests;
