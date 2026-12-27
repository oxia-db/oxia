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

//! The loop that alone changes the state of a shard.
//!
//! What moves the shard from one role to the next is a [`ShardChange`], which the loop takes one at a
//! time, in the order in which they come, but for a later term, which goes ahead. It runs in a task of
//! its own, with the state of the shard ([`ShardState`]), and gives it back in its next role: the loop
//! never waits for anything but the next change, and the end of the one under way.

use std::cmp::Reverse;
use std::collections::VecDeque;
use std::future::pending;
use std::mem;
use std::rc::Rc;

use oxia_async::{CancellationToken, Promise, Tasks, promise};
use oxia_db::{Database, DatabaseReader, INVALID_TERM};
use oxia_key::compare::Encoder;
use oxia_metrics::UpDownCounter;
use roble::Fs;
use tokio::sync::mpsc;

use crate::Role;
use crate::change::ShardChange;
use crate::context::ShardContext;
use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::state::{EndedChange, ShardRole, ShardState};
use crate::storage;

/// Makes the `changes` of the shard of `shard_ctx`, until its context is cancelled, by its holder
/// or as it is deleted, then closes it. It counts it in `leaders_count` or in `followers_count`.
pub(crate) async fn run_event_loop<F: Fs + 'static, R: ReplicationProvider + 'static>(
    shard_ctx: Rc<ShardContext<F, R>>,
    leaders_count: Rc<UpDownCounter>,
    followers_count: Rc<UpDownCounter>,
    mut changes: mpsc::UnboundedReceiver<Box<ShardChange>>,
) {
    let mut event_loop = EventLoop {
        shard_ctx,
        state: None,
        under_way: None,
        waiting: VecDeque::new(),
        leaders_count,
        followers_count,
        counted: None,
    };
    loop {
        tokio::select! {
            biased;
            // The last holder of the shard cancels it as it goes
            () = event_loop.shard_ctx.tasks.ctx().cancelled() => break,
            Some(change) = changes.recv() => event_loop.waiting.push_back(change),
            event = ended(&mut event_loop.under_way) => event_loop.on_event(event),
        }
        // A shard that was just deleted opens for none of those that wait
        while !event_loop.shard_ctx.tasks.is_closing()
            && event_loop.under_way.is_none()
            && let Some(change) = event_loop.next()
        {
            event_loop.start(change);
        }
        if let Some(under_way) = &event_loop.under_way
            && event_loop
                .waiting
                .iter()
                .any(|change| under_way.ends_for(change))
        {
            under_way.tasks.ctx().cancel();
        }
    }
    // The callers that wait hear that the shard is closed, and so do those that come
    drop(changes);
    event_loop.waiting.clear();
    // Apart, as every shard has this future, and few of them close
    let closed = Box::pin(event_loop.close()).await;
    event_loop.shard_ctx.closed.set(closed);
}

/// What only the event loop of a shard has: the state of the shard, which it alone changes.
struct EventLoop<F: Fs + 'static, R: ReplicationProvider + 'static> {
    shard_ctx: Rc<ShardContext<F, R>>,
    /// None while a change has it, or while the files of the shard aren't open: no call opened it yet,
    /// or they didn't open again after a failure. It is boxed for a shard at rest to be small.
    state: Option<Box<ShardState<F, R>>>,
    under_way: Option<UnderWay<F, R>>,
    /// The changes that wait for what is under way, in the order in which they came.
    waiting: VecDeque<Box<ShardChange>>,
    /// Where the shard counts itself, in the role `counted`: one that is open and doesn't lead is a
    /// follower, as Go's controllers count.
    leaders_count: Rc<UpDownCounter>,
    followers_count: Rc<UpDownCounter>,
    counted: Option<Role>,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> EventLoop<F, R> {
    /// What was under way ended with `event`, or its task panicked.
    fn on_event(&mut self, event: Option<Event<F, R>>) {
        self.under_way = None;
        match event {
            Some(Event::FilesOpened(Ok(state))) => {
                self.put(Some(state));
            }
            Some(Event::FilesOpened(Err(error))) => {
                if let Some(change) = self.waiting.pop_front() {
                    change.refuse(error);
                }
            }
            Some(Event::ChangeEnded(EndedChange {
                state,
                is_deleted,
                answer,
            })) => {
                self.put(state);
                // Whoever hears the answer finds the shard closed
                if is_deleted {
                    self.shard_ctx.tasks.ctx().cancel();
                }
                answer();
            }
            None => self.put(None),
        }
    }

    /// The change to start next: the first that came, but for a new term after the shard's, the
    /// latest of them, which goes ahead of the others. They are of earlier terms, and hear so once
    /// they start: an election doesn't wait for them, and needs this member.
    fn next(&mut self) -> Option<Box<ShardChange>> {
        // It opens the files first, if it can: the term of the shard isn't known until then
        if let Some(state) = &self.state {
            let term = state.term();
            let new_terms = self
                .waiting
                .iter()
                .enumerate()
                .filter_map(|(i, change)| Some((change.new_term_after(term)?, Reverse(i))));
            if let Some((_, Reverse(i))) = new_terms.max() {
                overtake(&mut self.waiting, i);
            }
        }
        self.waiting.pop_front()
    }

    /// Starts the change that `change` asks for, or the open of the files for it, which then
    /// waits ahead of the others. Nothing is under way then if it is refused: only a leader takes it.
    fn start(&mut self, change: Box<ShardChange>) {
        let ctx = self.shard_ctx.tasks.ctx().child_token();
        if let Some(state) = self.state.take() {
            if let Some((called, _)) = change.opens_with()
                && called != self.shard_ctx.namespace()
            {
                tracing::warn!(
                    namespace = self.shard_ctx.namespace(),
                    shard = self.shard_ctx.id,
                    called,
                    "The call names another namespace than the one of the shard, which it keeps"
                );
            }
            let term = change.term().max(state.term());
            let is_install = matches!(*change, ShardChange::InstallSnapshot { .. });
            let work = {
                let ctx = ctx.clone();
                async move { Event::ChangeEnded(state.make_change(&ctx, *change).await) }
            };
            self.under_way = Some(UnderWay::new(ctx, term, is_install, work));
            return;
        }
        let Some((namespace, key_sorting)) = change.opens_with() else {
            let role = Role::NotMember;
            change.refuse(ShardError::NotLeader { role });
            return;
        };
        let shard_ctx = Rc::clone(&self.shard_ctx);
        let opened = Box::pin(open(shard_ctx, namespace.to_owned(), key_sorting));
        self.waiting.push_front(change);
        // No change ends it early: the term of the shard isn't known until then
        let work = async move { Event::FilesOpened(opened.await) };
        self.under_way = Some(UnderWay::new(ctx, i64::MAX, false, work));
    }

    /// Takes the state back, in its next role, or none without the files.
    fn put(&mut self, state: Option<Box<ShardState<F, R>>>) {
        let role = state.as_deref().map(ShardRole::role);
        if role.is_none() {
            self.shard_ctx.become_closed();
        }
        let count_of = |role| match role {
            Role::Leader => &self.leaders_count,
            Role::NotMember | Role::Fenced | Role::Follower => &self.followers_count,
        };
        if let Some(before) = mem::replace(&mut self.counted, role) {
            count_of(before).dec();
        }
        if let Some(role) = role {
            count_of(role).inc();
        }
        self.state = state;
    }

    /// Closes the files, once what is `under_way` has ended, if anything is. The loop has ended:
    /// nothing else needs them.
    async fn close(&mut self) -> Result<(), ShardError> {
        if self.under_way.is_some() {
            let event = ended(&mut self.under_way).await;
            self.on_event(event);
        }
        let Some(state) = self.state.take() else {
            return Ok(());
        };
        let (log, db, _) = state.stop().await;
        let closed = storage::close(log, db).await;
        self.put(None);
        match &closed {
            Ok(()) => tracing::info!(shard = self.shard_ctx.id, "Closed the shard"),
            Err(error) => {
                tracing::error!(shard = self.shard_ctx.id, %error, "Closed the shard with error");
            }
        }
        closed
    }
}

/// What the shard waits for: a task that has its state, or that opens its files.
struct UnderWay<F: Fs + 'static, R: ReplicationProvider + 'static> {
    /// The task, in the context of the change.
    tasks: Tasks,
    /// The term of the change, or of the shard, the later one.
    term: i64,
    /// Whether it installs the snapshot of a leader.
    is_install: bool,
    event: Promise<Event<F, R>>,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> UnderWay<F, R> {
    /// Has a task of its own do `work`, in the context `ctx`: a change of `term`, which installs a
    /// snapshot if `is_install`.
    fn new(
        ctx: CancellationToken,
        term: i64,
        is_install: bool,
        work: impl Future<Output = Event<F, R>> + 'static,
    ) -> Self {
        let tasks = Tasks::new(ctx);
        let (resolver, event) = promise();
        tasks.spawn(async move { resolver.resolve(work.await) });
        UnderWay {
            tasks,
            term,
            is_install,
            event,
        }
    }

    /// Whether it ends for `change`, which waits for it, rather than wait for another server that
    /// may be gone. A change that the shard would refuse ends nothing.
    ///
    /// - A later term: the member has to take part in the election.
    /// - The deletion of the shard: a split that starts over deletes members that may still be
    ///   installing a snapshot.
    /// - The next snapshot, or the next stream, of the leader whose snapshot it installs, as its
    ///   next stream takes the place of the one before: it gave up on the first, whose connection
    ///   may be dead, which the server only notices after two hours. One that doesn't say its term
    ///   may be of an earlier leader.
    fn ends_for(&self, change: &ShardChange) -> bool {
        match change {
            ShardChange::NewTerm { .. } => change.new_term_after(self.term).is_some(),
            ShardChange::Delete { term, .. } => *term >= self.term,
            ShardChange::InstallSnapshot { term, .. } | ShardChange::Replicate { term, .. } => {
                self.is_install && *term == self.term && *term != INVALID_TERM
            }
            _ => false,
        }
    }
}

/// What a task that is under way ends with.
enum Event<F: Fs + 'static, R: ReplicationProvider + 'static> {
    /// The files are open, for the change that waits ahead of the others, or don't open.
    FilesOpened(Result<Box<ShardState<F, R>>, ShardError>),
    ChangeEnded(EndedChange<F, R>),
}

/// Puts the new term at `i` ahead of the changes that wait before it. A stream or a snapshot among
/// them whose leader doesn't say its term ends, as it would once it had started: it is of an earlier
/// term, and would be taken for one of the new term.
fn overtake(waiting: &mut VecDeque<Box<ShardChange>>, i: usize) {
    let overtaken: Vec<_> = waiting.drain(..i).collect();
    let new_term = waiting.pop_front();
    for change in overtaken.into_iter().rev() {
        let is_without_term = matches!(
            *change,
            ShardChange::Replicate {
                term: INVALID_TERM,
                ..
            } | ShardChange::InstallSnapshot {
                term: INVALID_TERM,
                ..
            }
        );
        if is_without_term {
            change.refuse(ShardError::StreamEnded);
        } else {
            waiting.push_front(change);
        }
    }
    if let Some(new_term) = new_term {
        waiting.push_front(new_term);
    }
}

/// What the task that is `under_way` ends with, or none if it panicked. It never comes if there is
/// no task.
async fn ended<F: Fs + 'static, R: ReplicationProvider + 'static>(
    under_way: &mut Option<UnderWay<F, R>>,
) -> Option<Event<F, R>> {
    match under_way {
        Some(under_way) => (&mut under_way.event).await.ok(),
        None => pending().await,
    }
}

/// Opens the files of the shard, in `namespace`, or where they opened before, with `key_sorting` if the
/// database is new. The snapshots that a previous run left go first, unless the files opened in this
/// one, which has its own.
async fn open<F: Fs + 'static, R: ReplicationProvider + 'static>(
    shard_ctx: Rc<ShardContext<F, R>>,
    namespace: String,
    key_sorting: Option<Encoder>,
) -> Result<Box<ShardState<F, R>>, ShardError> {
    let namespace = if let Some(opened) = shard_ctx.try_opened() {
        &opened.namespace
    } else {
        let removed = shard_ctx.config.databases.remove_snapshots(shard_ctx.id);
        removed.await.map_err(ShardError::SnapshotRemovalFailed)?;
        &namespace
    };
    let opened = storage::open(Rc::clone(&shard_ctx), namespace, key_sorting);
    let files = opened.await?;
    let (_, db, commit) = &files;
    shard_ctx.open_in(namespace);
    tracing::info!(
        namespace,
        shard = shard_ctx.id,
        term = db.reader().term().number,
        commit_offset = commit.committed().get(),
        "Opened the shard"
    );
    Ok(Box::new(ShardState::new(shard_ctx, files)))
}

#[cfg(test)]
#[path = "test/event_loop.rs"]
mod tests;
