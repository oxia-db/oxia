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

//! The change of a shard that is under way: its task has the state, or opens the files for it.

use std::future::pending;

use oxia_async::{CancellationToken, Promise, Tasks, promise};
use oxia_db::INVALID_TERM;
use roble::Fs;

use crate::Role;
use crate::error::ShardError;
use crate::messages::{ControlChange, ReplicationChange, ShardChange, Waiting};
use crate::replication::ReplicationProvider;
use crate::state::{EndedChange, ShardState};

/// What the shard waits for: a task that has its state, or that opens its files.
pub(crate) struct UnderWay<F: Fs + 'static, R: ReplicationProvider + 'static> {
    /// The task, in the context of the change.
    pub(crate) tasks: Tasks,
    pub(crate) event: Promise<Event<F, R>>,
    /// The call that asked for it, and the term that it said, for the logs.
    pub(crate) name: &'static str,
    pub(crate) said_term: i64,
    /// That term, or the one of the shard, the later one.
    pub(crate) term: i64,
    /// Whether it installs the snapshot of a leader.
    pub(crate) is_install: bool,
    /// The term and the role of the shard before a change of the coordinator. None for any other.
    pub(crate) control_before: Option<(i64, Role)>,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> UnderWay<F, R> {
    /// Has a task of its own do `work`, in the context `ctx`, for the call `name`, which said
    /// `said_term`.
    pub(crate) fn new(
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
    pub(crate) fn ends_for(&self, waiting: &Waiting) -> bool {
        let is_for_control = waiting.control.iter().any(|change| match &**change {
            ControlChange::NewTerm { .. } => change.new_term_after(self.term).is_some(),
            ControlChange::Delete { term, .. } => *term >= self.term,
            _ => false,
        });
        let is_next_of_leader = |change: &ReplicationChange| {
            let is_stream = !matches!(change, ReplicationChange::Truncate { .. });
            is_stream && change.term() == self.term && self.term != INVALID_TERM
        };
        is_for_control
            || self.is_install
                && waiting
                    .replication
                    .iter()
                    .any(|change| is_next_of_leader(change))
    }
}

/// What a task that is under way ends with.
pub(crate) enum Event<F: Fs + 'static, R: ReplicationProvider + 'static> {
    /// The files are open, for the change, or don't open.
    FilesOpened(Result<Box<ShardState<F, R>>, ShardError>, ShardChange),
    ChangeEnded(EndedChange<F, R>),
}

/// What the task that is `under_way` ends with, or none if it panicked. It never comes if there is
/// no task.
pub(crate) async fn ended<F: Fs + 'static, R: ReplicationProvider + 'static>(
    under_way: &mut Option<UnderWay<F, R>>,
) -> Option<Event<F, R>> {
    match under_way {
        Some(under_way) => (&mut under_way.event).await.ok(),
        None => pending().await,
    }
}
