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

//! How a shard changes: what a call asks for, what it makes void, and how the state goes from one change to
//! the next. [`Shard::change`] has them all go this way.

use std::cell::Cell;
use std::rc::Rc;

use oxia_async::{CancellationToken, Resolver};
use oxia_db::{Database, DatabaseReader, INVALID_TERM};
use oxia_key::compare::Encoder;
use roble::Fs;

use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::shard::ShardInner;
use crate::state::{Outcome, ShardState};
use crate::{Role, Shard};

/// What a call asks a shard to change.
#[derive(Clone, Copy)]
pub(crate) struct ChangeRequest {
    pub(crate) kind: ChangeKind,
    /// The term that the caller says, or [`INVALID_TERM`].
    pub(crate) term: i64,
    /// What a new term has the files open with, if the database is new.
    pub(crate) key_sorting: Option<Encoder>,
    /// Whether this binary supports the features that a new term pins: the shard refuses it otherwise.
    pub(crate) is_supported: bool,
}

/// The calls that change a shard, by their names in the logs, which are those of the server.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ChangeKind {
    // Of the coordinator
    NewTerm,
    BecomeLeader,
    AddFollower,
    RemoveObserver,
    FreezeShard,
    DeleteShard,
    // Of a leader on another server
    Truncate,
    Replicate,
    SendSnapshot,
}

/// What the shard knows of a change that was asked for, and hasn't ended.
pub(crate) struct PendingChange {
    request: ChangeRequest,
    /// What it waits for its turn in, and for another server.
    ctx: CancellationToken,
    /// Once it runs: the term that it is of, its own or the shard's, the later one.
    runs_in: Cell<Option<i64>>,
}

/// A change of a shard, from when it is asked for until it has ended, however it does: it is among the
/// changes of the shard for as long.
pub(crate) struct Change<F: Fs + 'static, R: ReplicationProvider + 'static> {
    shard: Shard<F, R>,
    pending: Rc<PendingChange>,
    /// The term and the role that the shard had, while the change has its state: that is gone if the change
    /// panics.
    took: Option<(i64, Role)>,
}

impl ChangeRequest {
    pub(crate) fn new(kind: ChangeKind, term: i64) -> Self {
        ChangeRequest {
            kind,
            term,
            key_sorting: None,
            is_supported: true,
        }
    }

    /// Whether a shard whose files aren't open opens them for it. Not for one that only a leader takes.
    fn opens_files(self) -> bool {
        use ChangeKind::{AddFollower, FreezeShard, RemoveObserver};
        !matches!(self.kind, AddFollower | RemoveObserver | FreezeShard)
    }

    /// The term that it fences the shard in, if it is after `term`, and if the shard takes it.
    fn new_term_after(self, term: i64) -> Option<i64> {
        let is_taken = self.kind == ChangeKind::NewTerm && self.is_supported && self.term > term;
        is_taken.then_some(self.term)
    }

    /// Whether the change that is `running` ends for this one, which was asked for later or not,
    /// rather than wait for another server that may be gone. One that the shard would refuse ends
    /// nothing.
    ///
    /// - A later term: the member has to take part in the election.
    /// - The deletion of the shard: a split that starts over deletes members that may still be
    ///   installing a snapshot.
    /// - The next snapshot, or the next stream, of the leader whose snapshot it installs, as its
    ///   next stream takes the place of the one before: it gave up on the first, whose connection
    ///   may be dead, which the server only notices after two hours. One that doesn't say its term
    ///   may be of an earlier leader.
    fn makes_void(self, running: &PendingChange, is_later: bool) -> bool {
        let Some(term) = running.runs_in.get() else {
            return false;
        };
        match self.kind {
            ChangeKind::NewTerm => self.new_term_after(term).is_some(),
            ChangeKind::DeleteShard => self.term >= term,
            ChangeKind::Replicate | ChangeKind::SendSnapshot => {
                let is_install = running.request.kind == ChangeKind::SendSnapshot;
                is_later && is_install && self.term == term && self.term != INVALID_TERM
            }
            _ => false,
        }
    }

    /// Whether it is the stream or the snapshot of a leader that doesn't say its term.
    fn is_stream_without_term(self) -> bool {
        matches!(self.kind, ChangeKind::Replicate | ChangeKind::SendSnapshot)
            && self.term == INVALID_TERM
    }

    fn is_of_coordinator(self) -> bool {
        !matches!(
            self.kind,
            ChangeKind::Truncate | ChangeKind::Replicate | ChangeKind::SendSnapshot
        )
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Change<F, R> {
    /// The change of `request`, behind all that wait, which waits in `ctx`.
    pub(crate) fn new(shard: &Shard<F, R>, request: ChangeRequest, ctx: CancellationToken) -> Self {
        let pending = Rc::new(PendingChange {
            request,
            ctx,
            runs_in: Cell::default(),
        });
        shard.inner.changes.borrow_mut().push(Rc::clone(&pending));
        let change = Change {
            shard: shard.clone(),
            pending,
            took: None,
        };
        change.end_void();
        change
    }

    /// Runs the change by `make`, once it has its `place`, and leaves the next state there. It opens the files
    /// first if they aren't open.
    pub(crate) async fn run<T>(
        &mut self,
        place: &mut Option<Box<ShardState<F, R>>>,
        make: impl AsyncFnOnce(ShardState<F, R>, &Shard<F, R>, &CancellationToken) -> Outcome<F, R, T>,
    ) -> Result<T, ShardError> {
        let (shard, ctx, request) = (
            self.shard.clone(),
            self.pending.ctx.clone(),
            self.pending.request,
        );
        // The lock can be got though the context is cancelled already: this would open the files of a shard
        // that was deleted meanwhile, which nobody closes
        if ctx.is_cancelled() {
            return Err(self.refusal());
        }
        if place.is_none() && request.opens_files() {
            *place = Some(Box::pin(self.open()).await?);
            shard.count(None, Some(shard.role()));
        }
        let state = self.start(place)?;
        // Apart: a task has room for the largest change otherwise, and moving it about would take most of a
        // stack
        let (next, result) = Box::pin(make(*state, &shard, &ctx)).await;
        self.end(place, next, result.is_ok());
        result
    }

    /// The state of the shard, whose files the change opens. The snapshots that a previous run left go first,
    /// unless the files opened in this one, which has its own.
    async fn open(&self) -> Result<Box<ShardState<F, R>>, ShardError> {
        let ShardInner {
            id,
            namespace,
            config,
            has_opened,
            ..
        } = &*self.shard.inner;
        if !has_opened.get() {
            let removed = config.databases.remove_snapshots(*id).await;
            removed.map_err(ShardError::SnapshotRemovalFailed)?;
        }
        let files = self
            .shard
            .open_files(self.pending.request.key_sorting)
            .await?;
        has_opened.set(true);
        let (_, db, commit) = &files;
        tracing::info!(
            namespace,
            shard = id,
            term = db.reader().term().number,
            commit_offset = commit.committed().get(),
            "Opened the shard"
        );
        Ok(Box::new(ShardState::new(&self.shard, files)))
    }

    /// Takes the state out of its `place`, for the change to start, unless nobody wants it any more since the
    /// files opened, or a later term waits: the election needs this member, and the others are of earlier
    /// terms.
    fn start(
        &mut self,
        place: &mut Option<Box<ShardState<F, R>>>,
    ) -> Result<Box<ShardState<F, R>>, ShardError> {
        if self.pending.ctx.is_cancelled() {
            return Err(self.refusal());
        }
        let (request, role) = (self.pending.request, self.shard.role());
        let Some(term) = place.as_ref().map(|state| state.term()) else {
            return Err(ShardError::NotLeader { role });
        };
        let changes = self.shard.inner.changes.borrow();
        let later = changes
            .iter()
            .filter_map(|c| c.request.new_term_after(term))
            .max();
        drop(changes);
        // One that says none is the next one, for a server without a coordinator
        let is_next_term = request.kind == ChangeKind::NewTerm && request.term == INVALID_TERM;
        if let Some(current) = later.filter(|later| request.term < *later && !is_next_term) {
            let term = request.term;
            return Err(match request.is_stream_without_term() {
                true => ShardError::StreamEnded,
                false => ShardError::TermInvalid { term, current },
            });
        }
        self.pending.runs_in.set(Some(request.term.max(term)));
        self.end_void();
        self.took = Some((term, role));
        place.take().ok_or(ShardError::NotLeader { role })
    }

    /// The change ended, and leaves `next` in its `place`, or none if the files are closed. A deletion that
    /// `is_made` ends the shard.
    fn end(
        &mut self,
        place: &mut Option<Box<ShardState<F, R>>>,
        next: Option<ShardState<F, R>>,
        is_made: bool,
    ) {
        let (shard, request, before) = (&self.shard, self.pending.request, self.took.take());
        if next.is_none() {
            shard.become_closed();
        }
        let after = next.as_ref().map(|next| (next.term(), shard.role()));
        shard.count(before.map(|(_, role)| role), after.map(|(_, role)| role));
        *place = next.map(Box::new);
        if request.kind == ChangeKind::DeleteShard && is_made {
            shard.inner.tasks.ctx().cancel();
        }
        // A leader of the later term calls this member only once the coordinator has had the answer: the
        // streams that wait and don't say their term are of earlier ones
        let is_new = matches!((before, after), (Some((before, was)), Some((after, is)))
            if after > before || is == Role::Leader && was != Role::Leader);
        if is_new && request.is_of_coordinator() {
            let changes = shard.inner.changes.borrow();
            for waiting in changes
                .iter()
                .filter(|c| c.request.is_stream_without_term())
            {
                waiting.ctx.cancel();
            }
        }
    }

    /// Why the change is refused, whose context is cancelled before it has started. That of a stream without
    /// a term is as the shard has a new leader.
    pub(crate) fn refusal(&self) -> ShardError {
        let is_closing = self.shard.inner.tasks.is_closing();
        match self.pending.request.is_stream_without_term() && !is_closing {
            true => ShardError::StreamEnded,
            false => self.shard.interrupted(),
        }
    }

    /// Leaves the list, and gives `result` to the caller. A failure is logged if they are gone: nobody else
    /// hears of it.
    pub(crate) fn answer<T>(
        self,
        answer: Resolver<Result<T, ShardError>>,
        result: Result<T, ShardError>,
    ) {
        let (id, ChangeRequest { kind, term, .. }) = (self.shard.inner.id, self.pending.request);
        drop(self);
        if let Err(Err(error)) = answer.try_resolve(result) {
            tracing::warn!(shard = id, term, %error, "{kind:?} failed");
        }
    }

    /// Ends the change that runs early, if another one makes it void. That can have been asked for
    /// before: the changes wait for their turn in the order in which their tasks start, which
    /// needn't be this one's.
    fn end_void(&self) {
        let changes = self.shard.inner.changes.borrow();
        let Some(at) = changes
            .iter()
            .position(|change| change.runs_in.get().is_some())
        else {
            return;
        };
        let (before, running, after) = (&changes[..at], &changes[at], &changes[at + 1..]);
        if before
            .iter()
            .any(|other| other.request.makes_void(running, false))
            || after
                .iter()
                .any(|other| other.request.makes_void(running, true))
        {
            running.ctx.cancel();
        }
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Drop for Change<F, R> {
    fn drop(&mut self) {
        let mut changes = self.shard.inner.changes.borrow_mut();
        changes.retain(|change| !Rc::ptr_eq(change, &self.pending));
        drop(changes);
        // It panicked, and its state went with it
        if let Some((_, role)) = self.took {
            self.shard.become_closed();
            self.shard.count(Some(role), None);
        }
    }
}

#[cfg(test)]
#[path = "test/change.rs"]
mod tests;
