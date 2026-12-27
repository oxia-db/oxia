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
//! What moves the shard from one role to the next is a [`ShardChange`]. Those of the coordinator and
//! those of the leaders on other servers come by a channel each. The loop makes one change at a time,
//! those of the coordinator first: an election waits for no stream. A change runs in a task of its own,
//! with the state of the shard ([`ShardState`]), and gives it back in its next role: the loop never
//! waits for anything but the next changes, and the end of the one under way.

use std::cmp::Reverse;
use std::future::pending;
use std::mem;
use std::rc::Rc;

use oxia_async::{CancellationToken, Promise, Tasks, promise};
use oxia_db::{Database, DatabaseReader, INVALID_TERM};
use oxia_key::compare::Encoder;
use oxia_metrics::UpDownCounter;
use roble::Fs;
use tokio::sync::mpsc::UnboundedReceiver;

use crate::Role;
use crate::change::{ControlChange, ReplicationChange, ShardChange};
use crate::context::ShardContext;
use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::state::{EndedChange, ShardState};
use crate::storage;

/// Makes the changes that come by `control` and by `replication`, until the context of the shard is
/// cancelled, by its holder or as it is deleted, then closes the shard. It counts it in `leaders_count`
/// or in `followers_count`.
pub(crate) async fn run_event_loop<F: Fs + 'static, R: ReplicationProvider + 'static>(
    shard_ctx: Rc<ShardContext<F, R>>,
    leaders_count: Rc<UpDownCounter>,
    followers_count: Rc<UpDownCounter>,
    control: UnboundedReceiver<Box<ControlChange>>,
    replication: UnboundedReceiver<Box<ReplicationChange>>,
) {
    let mut this = EventLoop {
        shard_ctx,
        state: None,
        under_way: None,
        control,
        control_waiting: Vec::new(),
        replication,
        replication_waiting: Vec::new(),
        leaders_count,
        followers_count,
        counted: None,
    };
    loop {
        // The end of the shard first, then what the coordinator asks for, then the leaders
        tokio::select! {
            biased;
            // The last holder of the shard cancels it as it goes
            () = this.shard_ctx.tasks.ctx().cancelled() => break,
            // None once the shard has no holder: that branch is off then
            1.. = this.control.recv_many(&mut this.control_waiting, usize::MAX) => {}
            1.. = this.replication.recv_many(&mut this.replication_waiting, usize::MAX) => {}
            event = ended(&mut this.under_way) => this.on_event(event),
        }
        // A shard that was just deleted opens for none of those that wait
        while !this.shard_ctx.tasks.is_closing()
            && this.under_way.is_none()
            && let Some(change) = this.next()
        {
            this.start(change);
        }
        if let Some(under_way) = &this.under_way
            && under_way.ends_for(&this.control_waiting, &this.replication_waiting)
        {
            under_way.tasks.ctx().cancel();
        }
    }
    // Apart, as every shard has this future, and few of them close
    let closed = Box::pin(this.close()).await;
    this.shard_ctx.closed.set(closed);
}

/// What only the event loop of a shard has: the state of the shard, which it alone changes.
struct EventLoop<F: Fs + 'static, R: ReplicationProvider + 'static> {
    shard_ctx: Rc<ShardContext<F, R>>,
    /// None while a change has it, or while the files of the shard aren't open: no call opened it yet,
    /// or they didn't open again after a failure. It is boxed for a shard at rest to be small.
    state: Option<Box<ShardState<F, R>>>,
    under_way: Option<UnderWay<F, R>>,
    /// Those of the coordinator, which go first, and those that wait, in the order in which they came.
    control: UnboundedReceiver<Box<ControlChange>>,
    control_waiting: Vec<Box<ControlChange>>,
    /// Those of the leaders on other servers.
    replication: UnboundedReceiver<Box<ReplicationChange>>,
    replication_waiting: Vec<Box<ReplicationChange>>,
    /// Where the shard counts itself, in the role `counted`: one that is open and doesn't lead is a
    /// follower, as Go's controllers count.
    leaders_count: Rc<UpDownCounter>,
    followers_count: Rc<UpDownCounter>,
    counted: Option<Role>,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> EventLoop<F, R> {
    /// The change to make next. Of the coordinator's, the latest term that is after the shard's goes
    /// first: the others are of earlier terms, and hear so once they start. The election needs this
    /// member.
    fn next(&mut self) -> Option<ShardChange> {
        // The term of the shard isn't known until its files are open
        let latest = self.state.as_ref().and_then(|state| {
            let (term, waiting) = (state.term(), self.control_waiting.iter().enumerate());
            let later = waiting.filter_map(|(i, c)| Some((c.new_term_after(term)?, Reverse(i))));
            later.max()
        });
        if !self.control_waiting.is_empty() {
            let i = latest.map_or(0, |(_, Reverse(i))| i);
            return Some(ShardChange::Control(self.control_waiting.remove(i)));
        }
        let has_any = !self.replication_waiting.is_empty();
        has_any.then(|| ShardChange::Replication(self.replication_waiting.remove(0)))
    }

    /// Starts `change`, or the open of the files for it. Nothing is under way then if it is refused:
    /// only a leader takes it.
    fn start(&mut self, change: ShardChange) {
        let shard_ctx = Rc::clone(&self.shard_ctx);
        let ctx = shard_ctx.tasks.ctx().child_token();
        let (name, said_term) = (change.name(), change.term());
        let Some(state) = self.state.take() else {
            let Some((namespace, key_sorting)) = change.opens_with() else {
                let role = Role::NotMember;
                let heard = change.refuse(ShardError::NotLeader { role });
                return self.log_unheard(name, said_term, heard);
            };
            let opened = Box::pin(open(shard_ctx, namespace.to_owned(), key_sorting));
            let work = async move { Event::FilesOpened(opened.await, change) };
            // No change ends it early: the term of the shard isn't known until then
            let term = i64::MAX;
            self.under_way = Some(UnderWay::new(ctx, name, said_term, term, work));
            return;
        };
        if let Some((called, _)) = change.opens_with()
            && called != shard_ctx.namespace()
        {
            tracing::warn!(
                namespace = shard_ctx.namespace(),
                shard = shard_ctx.id,
                called,
                "The call names another namespace than the one of the shard, which it keeps"
            );
        }
        let before = (state.term(), shard_ctx.role());
        let is_install = matches!(&change, ShardChange::Replication(change)
            if matches!(**change, ReplicationChange::InstallSnapshot { .. }));
        let is_control = matches!(change, ShardChange::Control(_));
        let work = {
            let ctx = ctx.clone();
            async move { Event::ChangeEnded(state.make_change(&shard_ctx, &ctx, change).await) }
        };
        let term = said_term.max(before.0);
        self.under_way = Some(UnderWay {
            is_install,
            control_before: is_control.then_some(before),
            ..UnderWay::new(ctx, name, said_term, term, work)
        });
    }

    /// What was under way ended with `event`, or its task panicked.
    fn on_event(&mut self, event: Option<Event<F, R>>) {
        let Some(under_way) = self.under_way.take() else {
            return;
        };
        let heard = match event {
            Some(Event::FilesOpened(Ok(state), change)) => {
                self.put(Some(state));
                // It goes first of its own
                match change {
                    ShardChange::Control(change) => self.control_waiting.insert(0, change),
                    ShardChange::Replication(change) => self.replication_waiting.insert(0, change),
                }
                Ok(())
            }
            Some(Event::FilesOpened(Err(error), change)) => change.refuse(error),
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
                if let Some((term, role)) = under_way.control_before {
                    self.end_earlier_leaders(term, role);
                }
                answer()
            }
            None => {
                self.put(None);
                Ok(())
            }
        };
        self.log_unheard(under_way.name, under_way.said_term, heard);
    }

    /// Ends the streams and the snapshots that wait of the leaders that don't say their term, once a
    /// change of the coordinator raised the term, which was `term`, or made this member its leader,
    /// whose role was `role`. They are of earlier leaders: one of the later term calls this member only
    /// once the coordinator has had the answer.
    fn end_earlier_leaders(&mut self, term: i64, role: Role) {
        let is_later = self.state.as_ref().is_some_and(|state| state.term() > term);
        let has_become_leader = role != Role::Leader && self.shard_ctx.role() == Role::Leader;
        if !is_later && !has_become_leader {
            return;
        }
        while let Ok(change) = self.replication.try_recv() {
            self.replication_waiting.push(change);
        }
        let ended: Vec<_> = (self.replication_waiting)
            .extract_if(.., |change| {
                change.term() == INVALID_TERM
                    && !matches!(**change, ReplicationChange::Truncate { .. })
            })
            .collect();
        for change in ended {
            let change = ShardChange::Replication(change);
            let name = change.name();
            let heard = change.refuse(ShardError::StreamEnded);
            self.log_unheard(name, INVALID_TERM, heard);
        }
    }

    /// Logs the failure of the change of the call `name`, which said `term`, if its caller is gone:
    /// nobody else hears of it.
    fn log_unheard(&self, name: &str, term: i64, heard: Result<(), ShardError>) {
        if let Err(error) = heard {
            tracing::warn!(shard = self.shard_ctx.id, term, %error, "{name} failed");
        }
    }

    /// Takes the state back, in its next role, or none without the files.
    fn put(&mut self, state: Option<Box<ShardState<F, R>>>) {
        if state.is_none() {
            self.shard_ctx.become_closed();
        }
        let role = state.is_some().then(|| self.shard_ctx.role());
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

    /// Closes the files, once what is under way has ended, if anything is. The loop has ended: nothing
    /// else needs them. The callers that wait hear that the shard is closed, and so do those that come.
    async fn close(&mut self) -> Result<(), ShardError> {
        self.control.close();
        self.replication.close();
        while self.control.try_recv().is_ok() {}
        while self.replication.try_recv().is_ok() {}
        self.control_waiting.clear();
        self.replication_waiting.clear();
        if self.under_way.is_some() {
            let event = ended(&mut self.under_way).await;
            self.on_event(event);
            // The one that the files opened for
            self.control_waiting.clear();
            self.replication_waiting.clear();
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
    event: Promise<Event<F, R>>,
    /// The call that asked for it, and the term that it said, for the logs.
    name: &'static str,
    said_term: i64,
    /// That term, or the one of the shard, the later one.
    term: i64,
    /// Whether it installs the snapshot of a leader.
    is_install: bool,
    /// The term and the role of the shard before a change of the coordinator. None for any other.
    control_before: Option<(i64, Role)>,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> UnderWay<F, R> {
    /// Has a task of its own do `work`, in the context `ctx`, for the call `name`, which said
    /// `said_term`.
    fn new(
        ctx: CancellationToken,
        name: &'static str,
        said_term: i64,
        term: i64,
        work: impl Future<Output = Event<F, R>> + 'static,
    ) -> Self {
        let tasks = Tasks::new(ctx);
        let (resolver, event) = promise();
        tasks.spawn(async move { resolver.resolve(work.await) });
        UnderWay {
            tasks,
            event,
            name,
            said_term,
            term,
            is_install: false,
            control_before: None,
        }
    }

    /// Whether it ends for a change that waits for it, rather than wait for another server that may be
    /// gone. One that the shard would refuse ends nothing.
    ///
    /// - A later term: the member has to take part in the election.
    /// - The deletion of the shard: a split that starts over deletes members that may still be
    ///   installing a snapshot.
    /// - The next snapshot, or the next stream, of the leader whose snapshot it installs, as its
    ///   next stream takes the place of the one before: it gave up on the first, whose connection
    ///   may be dead, which the server only notices after two hours. One that doesn't say its term
    ///   may be of an earlier leader.
    fn ends_for(
        &self,
        control: &[Box<ControlChange>],
        replication: &[Box<ReplicationChange>],
    ) -> bool {
        let is_for_control = control.iter().any(|change| match &**change {
            ControlChange::NewTerm { .. } => change.new_term_after(self.term).is_some(),
            ControlChange::Delete { term, .. } => *term >= self.term,
            _ => false,
        });
        let is_next_of_leader = |change: &Box<ReplicationChange>| {
            let is_stream = !matches!(**change, ReplicationChange::Truncate { .. });
            is_stream && change.term() == self.term && self.term != INVALID_TERM
        };
        is_for_control || self.is_install && replication.iter().any(is_next_of_leader)
    }
}

/// What a task that is under way ends with.
enum Event<F: Fs + 'static, R: ReplicationProvider + 'static> {
    /// The files are open, for the change, or don't open.
    FilesOpened(Result<Box<ShardState<F, R>>, ShardError>, ShardChange),
    ChangeEnded(EndedChange<F, R>),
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
    Ok(Box::new(ShardState::new(&shard_ctx, files)))
}

#[cfg(test)]
#[path = "test/event_loop.rs"]
mod tests;
