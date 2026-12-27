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

//! A shard on this server: what everyone holds of it, how it starts and closes, and the loop that alone
//! changes its state.

use std::cell::{Cell, OnceCell, RefCell};
use std::fmt;
use std::rc::Rc;

use oxia_async::{CancellationToken, Tasks};
#[cfg(any(test, feature = "test-util"))]
use oxia_db::WeakDbReader;
use oxia_db::{Database, DatabaseReader, INVALID_TERM};
use oxia_key::compare::Encoder;
use oxia_metrics::UpDownCounter;
use roble::Fs;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

use crate::change::{
    ControlChange, Event, ReplicationChange, ShardChange, UnderWay, Waiting, ended,
};
use crate::error::ShardError;
#[cfg(any(test, feature = "test-util"))]
use crate::log::LogReader;
use crate::replication::ReplicationProvider;
use crate::state::{EndedChange, ShardState};
use crate::storage;
use crate::view::{Opened, View};
use crate::{DirectorConfig, LeaderCount, Role};

/// A shard of a [`Director`](crate::Director), on this server, beside its other members on theirs. It
/// has the traits of all of its callers. The clients take what it shows, and the other calls are
/// changes for its event loop to make.
///
/// The calls of the coordinator and of the leaders of other servers open it, and move it from one
/// state to the next, one at a time. Those that wait start in the order in which they came, but the
/// coordinator's go ahead of the leaders', and the latest [term](crate::ShardControl::new_term) after
/// the shard's ahead of them all. A call goes on to its end even if its caller goes away, but for
/// [`become_leader`](crate::ShardControl::become_leader). The one under way ends early for a later
/// term, if it waits for another server, and so it does for the
/// [deletion](crate::ShardControl::delete) of the shard, and for the next
/// [snapshot](crate::ShardReplication::install_snapshot) of the same leader.
///
/// Once it is [closed](Self::close), or [deleted](crate::ShardControl::delete), or once its director
/// closes or is dropped, it refuses every call, with [`ShardError::Closed`].
///
/// This is a handle, whose clones are the same shard: its director has one, and so do its calls, its
/// event loop, and the parts of its state. The shard doesn't end as they are dropped.
pub struct Shard<F: Fs, R> {
    pub(crate) inner: Rc<ShardInner<F, R>>,
}

/// What a shard has, but for its [state](ShardState), which its event loop alone has.
pub(crate) struct ShardInner<F: Fs, R> {
    pub(crate) id: i64,
    /// The configuration of its director.
    pub(crate) config: Rc<DirectorConfig<F, R>>,
    /// The event loop. The context is a child of the director's, and the parent of those of the parts:
    /// once it is cancelled, the shard is closed, or closes. It answers no call from then on: another
    /// member may lead it since, and what this one has is then old.
    ///
    /// No part of the shard waits for its [close](Shard::close): the loop waits for the part.
    pub(crate) tasks: Tasks,
    /// What the shard shows. A change of it leaves the one from before until its next state begins. A
    /// leader is the exception: it takes its own down before anything else as it stops, for its
    /// clients, and for a coordinator that checks that the shard has one.
    ///
    /// The leader's has a handle on the quorum, which has one on the shard: the event loop takes it down
    /// as it ends.
    pub(crate) view: RefCell<View<F, R>>,
    /// How the files closed, for the first who closes the shard. The loop sets it as the last that it
    /// does: until then, and if it panics, it is [`ShardError::Closed`].
    pub(crate) closed: Cell<Result<(), ShardError>>,
    /// Empty until the files open for the first time. In a box, for a shard at rest to be small.
    pub(crate) opened: OnceCell<Box<Opened>>,
    /// Counts the shards of the slot that lead.
    pub(crate) leaders: LeaderCount,
    /// To the event loop: what the coordinator asks for, and the leaders on other servers. No part of
    /// the shard sends a change and waits for its answer: the loop, or the change under way, waits for
    /// the part.
    pub(crate) control: UnboundedSender<Box<ControlChange>>,
    pub(crate) replication: UnboundedSender<Box<ReplicationChange>>,
    /// The database and the log since the files opened last, for the tests, which look at them in any
    /// state.
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) files: RefCell<Option<(WeakDbReader<F>, LogReader)>>,
}

impl<F: Fs, R> Clone for Shard<F, R> {
    fn clone(&self) -> Self {
        let inner = Rc::clone(&self.inner);
        Shard { inner }
    }
}

impl<F: Fs, R> fmt::Debug for Shard<F, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Shard")
            .field("id", &self.inner.id)
            .finish_non_exhaustive()
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Shard<F, R> {
    /// The shard `id` of the director of `config`, which no call opened yet, and its event loop. `ctx`
    /// is its context, whose parent ends it. It counts itself in `leaders_count` or in
    /// `followers_count`, and in `leaders` while it serves its clients.
    pub(crate) fn new(
        ctx: CancellationToken,
        id: i64,
        config: Rc<DirectorConfig<F, R>>,
        leaders: LeaderCount,
        leaders_count: Rc<UpDownCounter>,
        followers_count: Rc<UpDownCounter>,
    ) -> Self {
        let (control, of_control) = unbounded_channel();
        let (replication, of_replication) = unbounded_channel();
        let inner = ShardInner {
            id,
            config,
            tasks: Tasks::new(ctx),
            view: RefCell::new(View::Closed),
            closed: Cell::new(Err(ShardError::Closed)),
            opened: OnceCell::new(),
            leaders,
            control,
            replication,
            #[cfg(any(test, feature = "test-util"))]
            files: RefCell::default(),
        };
        let shard = Shard {
            inner: Rc::new(inner),
        };
        let events = shard.clone().run_event_loop(
            of_control,
            of_replication,
            leaders_count,
            followers_count,
        );
        shard.inner.tasks.spawn(events);
        shard
    }

    /// Closes the shard, as the server shuts down. Closing it again does nothing.
    ///
    /// # Errors
    ///
    /// Those of the log and of the database, which are logged too: both close even if one of them
    /// fails to. [`ShardError::Closed`] if a task that had them panicked. It closes all the same.
    pub async fn close(&self) -> Result<(), ShardError> {
        self.inner.tasks.close().await;
        self.inner.closed.replace(Ok(()))
    }

    /// Makes the changes that come, until the context of the shard is cancelled, by its director, by its
    /// close, or as it is deleted. Then it closes the files.
    ///
    /// It makes one change at a time, those of the coordinator first: an election waits for no stream.
    /// A change runs in a task of its own, with the state of the shard, and gives it back as its
    /// next one: the loop waits for nothing but the next changes, and the end of the one under way.
    async fn run_event_loop(
        self,
        control: UnboundedReceiver<Box<ControlChange>>,
        replication: UnboundedReceiver<Box<ReplicationChange>>,
        leaders_count: Rc<UpDownCounter>,
        followers_count: Rc<UpDownCounter>,
    ) {
        let mut waiting = Waiting::new(control, replication);
        let ctx = self.inner.tasks.ctx();
        // None while a change has it, or while the files of the shard aren't open: no call opened it yet,
        // or they didn't open again after a failure. It is boxed for a shard at rest to be small
        let mut state: Option<Box<ShardState<F, R>>> = None;
        let mut under_way: Option<UnderWay<F, R>> = None;
        // Where the shard counts itself. One that is open and doesn't lead is a follower, as Go's
        // controllers count
        let mut counted: Option<&UpDownCounter> = None;
        while !ctx.is_cancelled() || under_way.is_some() {
            // The end of the shard first, then what the coordinator asks for, then the leaders
            tokio::select! {
                biased;
                // No change starts from now on, and the one under way ends
                () = ctx.cancelled(), if !waiting.from_coordinator.is_closed() => waiting.close(),
                1.. = waiting.from_coordinator.recv_many(&mut waiting.control, usize::MAX) => {}
                1.. = waiting.from_leaders.recv_many(&mut waiting.replication, usize::MAX) => {}
                event = ended(&mut under_way) => {
                    if let Some(under_way) = under_way.take() {
                        state = self.end(under_way, event, &mut waiting);
                    }
                    let count = state.is_some().then(|| match self.role() {
                        Role::Leader => &*leaders_count,
                        Role::NotMember | Role::Fenced | Role::Follower => &*followers_count,
                    });
                    if let Some(count) = count {
                        count.inc();
                    }
                    if let Some(before) = std::mem::replace(&mut counted, count) {
                        before.dec();
                    }
                }
            }
            // A shard that was just deleted opens for none of those that wait
            while !ctx.is_cancelled()
                && under_way.is_none()
                && let Some(change) = waiting.next(state.as_ref().map(|state| state.term()))
            {
                under_way = self.start(state.take(), change);
            }
            if let Some(under_way) = &under_way
                && under_way.ends_for(&waiting)
            {
                under_way.tasks.ctx().cancel();
            }
        }
        waiting.close();
        // Apart, as every shard has this future, and few of them close
        let closed = Box::pin(self.close_files(state)).await;
        if let Some(count) = counted {
            count.dec();
        }
        self.become_closed();
        self.inner.closed.set(closed);
    }

    /// Starts `change` on `state`, or the open of the files for it, without one. Nothing is under way
    /// then if it is refused: only a leader takes it.
    fn start(
        &self,
        state: Option<Box<ShardState<F, R>>>,
        change: ShardChange,
    ) -> Option<UnderWay<F, R>> {
        let (shard, ctx) = (self.clone(), self.inner.tasks.ctx().child_token());
        let (name, said_term) = (change.name(), change.term());
        let Some(state) = state else {
            let Some((namespace, key_sorting)) = change.opens_with() else {
                let role = Role::NotMember;
                let heard = change.refuse(ShardError::NotLeader { role });
                self.log_unheard(name, said_term, heard);
                return None;
            };
            let opened = Box::pin(shard.open_files(namespace.to_owned(), key_sorting));
            let work = async move { Event::FilesOpened(opened.await, change) };
            // No change ends it early: the term of the shard isn't known until then
            let term = i64::MAX;
            return Some(UnderWay::new(ctx, name, said_term, term, work));
        };
        if let Some((called, _)) = change.opens_with()
            && called != self.namespace()
        {
            tracing::warn!(
                namespace = self.namespace(),
                shard = self.inner.id,
                called,
                "The call names another namespace than the one of the shard, which it keeps"
            );
        }
        let before = (state.term(), self.role());
        let is_install = matches!(&change, ShardChange::Replication(change)
            if matches!(**change, ReplicationChange::InstallSnapshot { .. }));
        let is_control = matches!(change, ShardChange::Control(_));
        let work = {
            let ctx = ctx.clone();
            async move { Event::ChangeEnded(state.make_change(&shard, &ctx, change).await) }
        };
        let term = said_term.max(before.0);
        Some(UnderWay {
            is_install,
            control_before: is_control.then_some(before),
            ..UnderWay::new(ctx, name, said_term, term, work)
        })
    }

    /// What was `under_way` ended with `event`, or its task panicked. Gives the answer, and gives back
    /// the next state, or none without the files.
    fn end(
        &self,
        under_way: UnderWay<F, R>,
        event: Option<Event<F, R>>,
        waiting: &mut Waiting,
    ) -> Option<Box<ShardState<F, R>>> {
        let (state, heard) = match event {
            Some(Event::FilesOpened(Ok(state), change)) => {
                waiting.put_back(change);
                (Some(state), Ok(()))
            }
            Some(Event::FilesOpened(Err(error), change)) => (None, change.refuse(error)),
            Some(Event::ChangeEnded(EndedChange {
                state,
                is_deleted,
                answer,
            })) => {
                // Whoever hears the answer finds the shard closed
                if state.is_none() {
                    self.become_closed();
                }
                if is_deleted {
                    self.inner.tasks.ctx().cancel();
                }
                // A leader of the later term calls this member only once the coordinator has had the
                // answer: the streams that wait and don't say their term are of earlier ones
                if let Some((term, role)) = under_way.control_before
                    && (state.as_ref().is_some_and(|state| state.term() > term)
                        || role != Role::Leader && self.role() == Role::Leader)
                {
                    for change in waiting.take_streams_without_term() {
                        let name = change.name();
                        let heard = change.refuse(ShardError::StreamEnded);
                        self.log_unheard(name, INVALID_TERM, heard);
                    }
                }
                (state, answer())
            }
            None => {
                self.become_closed();
                (None, Ok(()))
            }
        };
        self.log_unheard(under_way.name, under_way.said_term, heard);
        state
    }

    /// Logs the failure of the change of the call `name`, which said `term`, if its caller is gone:
    /// nobody else hears of it.
    fn log_unheard(&self, name: &str, term: i64, heard: Result<(), ShardError>) {
        if let Err(error) = heard {
            tracing::warn!(shard = self.inner.id, term, %error, "{name} failed");
        }
    }

    /// Opens the files of the shard, in `namespace`, or where they opened before, with `key_sorting` if
    /// the database is new. The snapshots that a previous run left go first, unless the files opened in
    /// this one, which has its own.
    async fn open_files(
        self,
        namespace: String,
        key_sorting: Option<Encoder>,
    ) -> Result<Box<ShardState<F, R>>, ShardError> {
        let ShardInner { id, config, .. } = &*self.inner;
        let namespace = if let Some(opened) = self.try_opened() {
            &opened.namespace
        } else {
            let removed = config.databases.remove_snapshots(*id).await;
            removed.map_err(ShardError::SnapshotRemovalFailed)?;
            &namespace
        };
        let files = storage::open(&self, namespace, key_sorting).await?;
        let (_, db, commit) = &files;
        self.open_in(namespace);
        tracing::info!(
            namespace,
            shard = id,
            term = db.reader().term().number,
            commit_offset = commit.committed().get(),
            "Opened the shard"
        );
        Ok(Box::new(ShardState::new(&self, files)))
    }

    /// Closes the files, once `state`, which has them if they are open, has stopped.
    async fn close_files(&self, state: Option<Box<ShardState<F, R>>>) -> Result<(), ShardError> {
        let Some(state) = state else {
            return Ok(());
        };
        let (log, db, _) = state.stop().await;
        let closed = storage::close(log, db).await;
        match &closed {
            Ok(()) => tracing::info!(shard = self.inner.id, "Closed the shard"),
            Err(error) => {
                tracing::error!(shard = self.inner.id, %error, "Closed the shard with error");
            }
        }
        closed
    }
}

#[cfg(test)]
#[path = "test/shard.rs"]
mod tests;
