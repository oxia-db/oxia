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

//! How a shard changes: the loop that makes the changes, one at a time. The calls that ask for them are
//! in `handler`, those of the trait [`ShardControl`](crate::ShardControl) and of
//! [`ShardReplication`](crate::ShardReplication).

use std::rc::Rc;

use oxia_db::{Database, DatabaseReader, INVALID_TERM};
use oxia_key::compare::Encoder;
use oxia_metrics::UpDownCounter;
use roble::Fs;
use tokio::sync::mpsc::UnboundedReceiver;

use crate::error::ShardError;
use crate::messages::{ControlChange, ReplicationChange, ShardChange, Waiting};
use crate::replication::ReplicationProvider;
use crate::shard::ShardInner;
use crate::state::{EndedChange, Event, ShardState, UnderWay, ended};
use crate::{Role, Shard};

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Shard<F, R> {
    /// The control path of the shard: makes the changes that come, until the context of the shard
    /// is cancelled, by its director, by its close, or as it is deleted. Then it closes the files.
    ///
    /// It makes one change at a time, those of the coordinator first: an election waits for no stream.
    /// A change runs in a task of its own, with the state of the shard, and gives it back as its
    /// next one: the loop waits for nothing but the next changes, and the end of the one under way.
    pub(crate) async fn run_control_loop(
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
        Box::pin(self.close_files(state)).await;
        if let Some(count) = counted {
            count.dec();
        }
        self.become_closed();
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
            let opened = Box::pin(shard.open_state(namespace.to_owned(), key_sorting));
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

    /// The state of the shard, whose files a change opens in `namespace`, or where they opened
    /// before, with `key_sorting` if the database is new. The snapshots that a previous run left go
    /// first, unless the files opened in this one, which has its own.
    async fn open_state(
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
        let files = self.open_files(namespace, key_sorting).await?;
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

    /// Closes the files, once `state`, which has them if they are open, has stopped, and every reader of
    /// the database is dropped, such as those of the reads in progress. Both close even if one fails to,
    /// which nobody but the log hears of.
    async fn close_files(&self, state: Option<Box<ShardState<F, R>>>) {
        let Some(state) = state else {
            return;
        };
        let (log, db, _) = state.stop().await;
        let log = log.close().await;
        match db.close().await.map_err(ShardError::from).and(log) {
            Ok(()) => tracing::info!(shard = self.inner.id, "Closed the shard"),
            Err(error) => {
                tracing::error!(shard = self.inner.id, %error, "Closed the shard with error");
            }
        }
    }
}

#[cfg(test)]
#[path = "test/shard_control.rs"]
mod tests;
