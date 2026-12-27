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

//! What a shard is asked to change, by the coordinator, and by the leaders on other servers, what waits
//! of it, and what is under way.

use std::cmp::Reverse;
use std::future::pending;

use oxia_async::{CancellationToken, Promise, Resolver, Tasks, promise};
use oxia_db::{INVALID_TERM, feature};
use oxia_key::compare::Encoder;
use oxia_stream::{Replies, Requests};
use roble::Fs;
use tokio::sync::mpsc::UnboundedReceiver;

use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::state::{EndedChange, ShardState};
use crate::{FencedHead, Leadership, NewFollower, NewTermConfig, Role, SplitRange};

/// What the caller of a change waits for. Dropped, it tells them that the shard is closed.
pub(crate) type Answer<T> = Resolver<Result<T, ShardError>>;

/// What a shard is asked to change. The event loop of the [`Shard`](crate::Shard) makes one change at a time. The
/// reads, the writes and the status change no state, and never go through the loop.
pub(crate) enum ShardChange {
    Control(Box<ControlChange>),
    Replication(Box<ReplicationChange>),
}

/// What the coordinator asks a shard to change.
pub(crate) enum ControlChange {
    /// Be fenced in `term`, for an election.
    NewTerm {
        namespace: String,
        /// The one after the shard's, without one.
        term: Option<i64>,
        config: Option<NewTermConfig>,
        /// Told where the log ends, once the shard is fenced.
        answer: Answer<FencedHead>,
    },
    /// Lead your term.
    BecomeLeader {
        namespace: String,
        leadership: Leadership,
        /// Told once the shard serves its clients. If its caller goes away, the election ends.
        answer: Answer<()>,
    },
    /// Send your log to one more member. Only a leader takes it, and the two after it.
    AddFollower {
        new_follower: NewFollower,
        /// Told once the log of the member ends where it matches the leader's.
        answer: Answer<()>,
    },
    /// Stop sending your log to the observer `follower` of `target_shard`.
    RemoveObserver {
        term: i64,
        follower: String,
        target_shard: i64,
        /// Told once its stream has ended.
        answer: Answer<()>,
    },
    /// Refuse the writes of the clients, or take them again.
    Freeze {
        term: i64,
        frozen: bool,
        /// Told the offset of the last entry, once it is durable.
        answer: Answer<i64>,
    },
    /// Go, with your files, unless `term` is before yours.
    Delete {
        namespace: String,
        term: i64,
        /// Told once the files are gone.
        answer: Answer<()>,
    },
}

/// What a leader on another server asks a shard to change.
pub(crate) enum ReplicationChange {
    /// Drop the entries after `head_offset`, and follow the leader of `term`, which sends this.
    Truncate {
        namespace: String,
        term: i64,
        head_offset: i64,
        /// Told the offset of the last entry left.
        answer: Answer<i64>,
    },
    /// Take the entries of `stream`, of the leader of `term`.
    Replicate {
        namespace: String,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
        /// Told as the stream starts, with the promise of how it ends.
        answer: Answer<Promise<Result<(), ShardError>>>,
    },
    /// Put the snapshot of `stream`, of the leader of `term`, in the place of your log and of your
    /// database.
    InstallSnapshot {
        namespace: String,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
        /// Told once the shard follows with the snapshot, and has told the leader so.
        answer: Answer<()>,
    },
}

/// A stream of the leader of a shard: what it sends, and the replies to it.
#[derive(Debug)]
pub(crate) struct Stream {
    pub(crate) requests: Requests,
    pub(crate) replies: Replies,
}

/// Gives `result` to the caller of a change, who logs a failure. The error if they are gone: the change
/// went on without them, and nobody else hears of it.
pub(crate) fn give<T>(answer: Answer<T>, result: Result<T, ShardError>) -> Result<(), ShardError> {
    match answer.try_resolve(result) {
        Err(Err(unheard)) => Err(unheard),
        _ => Ok(()),
    }
}

impl ShardChange {
    /// The call that asks for it, as the server names it, for the logs.
    pub(crate) fn name(&self) -> &'static str {
        match self {
            ShardChange::Control(change) => match **change {
                ControlChange::NewTerm { .. } => "NewTerm",
                ControlChange::BecomeLeader { .. } => "BecomeLeader",
                ControlChange::AddFollower { .. } => "AddFollower",
                ControlChange::RemoveObserver { .. } => "RemoveObserver",
                ControlChange::Freeze { .. } => "FreezeShard",
                ControlChange::Delete { .. } => "DeleteShard",
            },
            ShardChange::Replication(change) => match **change {
                ReplicationChange::Truncate { .. } => "Truncate",
                ReplicationChange::Replicate { .. } => "Replicate",
                ReplicationChange::InstallSnapshot { .. } => "SendSnapshot",
            },
        }
    }

    /// The term that the caller says, or [`INVALID_TERM`].
    pub(crate) fn term(&self) -> i64 {
        match self {
            ShardChange::Control(change) => match **change {
                ControlChange::NewTerm { term, .. } => term.unwrap_or(INVALID_TERM),
                ControlChange::BecomeLeader { ref leadership, .. } => leadership.term,
                ControlChange::AddFollower {
                    ref new_follower, ..
                } => new_follower.term,
                ControlChange::RemoveObserver { term, .. }
                | ControlChange::Freeze { term, .. }
                | ControlChange::Delete { term, .. } => term,
            },
            ShardChange::Replication(change) => change.term(),
        }
    }

    /// The namespace, and the key sorting if any, that a shard whose files aren't open opens them
    /// with first. None for a change that only a leader takes.
    pub(crate) fn opens_with(&self) -> Option<(&str, Option<Encoder>)> {
        let namespace = match self {
            ShardChange::Control(change) => match &**change {
                ControlChange::NewTerm {
                    namespace, config, ..
                } => {
                    let key_sorting = config.as_ref().and_then(|config| config.key_sorting);
                    return Some((namespace, key_sorting));
                }
                ControlChange::BecomeLeader { namespace, .. }
                | ControlChange::Delete { namespace, .. } => namespace,
                ControlChange::AddFollower { .. }
                | ControlChange::RemoveObserver { .. }
                | ControlChange::Freeze { .. } => return None,
            },
            ShardChange::Replication(change) => match &**change {
                ReplicationChange::Truncate { namespace, .. }
                | ReplicationChange::Replicate { namespace, .. }
                | ReplicationChange::InstallSnapshot { namespace, .. } => namespace,
            },
        };
        Some((namespace, None))
    }

    /// Answers with `error`, without a change, as [`give`] does.
    pub(crate) fn refuse(self, error: ShardError) -> Result<(), ShardError> {
        match self {
            ShardChange::Control(change) => match *change {
                ControlChange::NewTerm { answer, .. } => give(answer, Err(error)),
                ControlChange::Freeze { answer, .. } => give(answer, Err(error)),
                ControlChange::BecomeLeader { answer, .. }
                | ControlChange::AddFollower { answer, .. }
                | ControlChange::RemoveObserver { answer, .. }
                | ControlChange::Delete { answer, .. } => give(answer, Err(error)),
            },
            ShardChange::Replication(change) => match *change {
                ReplicationChange::Truncate { answer, .. } => give(answer, Err(error)),
                ReplicationChange::Replicate { answer, .. } => give(answer, Err(error)),
                ReplicationChange::InstallSnapshot { answer, .. } => give(answer, Err(error)),
            },
        }
    }
}

impl ControlChange {
    /// The term that it fences the shard in, if it is after `term`, and if this binary supports the
    /// features that it pins: the shard refuses it otherwise.
    pub(crate) fn new_term_after(&self, term: i64) -> Option<i64> {
        let ControlChange::NewTerm {
            term: Some(new),
            config,
            ..
        } = self
        else {
            return None;
        };
        let pinned = config.iter().flat_map(|config| &config.features);
        let is_taken = *new > term && feature::unsupported(pinned.copied()).is_empty();
        is_taken.then_some(*new)
    }
}

impl ReplicationChange {
    /// The term that the leader says, or [`INVALID_TERM`].
    pub(crate) fn term(&self) -> i64 {
        match *self {
            ReplicationChange::Truncate { term, .. }
            | ReplicationChange::Replicate { term, .. }
            | ReplicationChange::InstallSnapshot { term, .. } => term,
        }
    }
}

/// The changes that wait for their turn, in the order in which they came: those of the coordinator, and
/// those of the leaders on other servers, which come by a channel each.
#[expect(
    clippy::vec_box,
    reason = "a channel keeps room for 32 changes, for every shard, and gives them in their boxes"
)]
pub(crate) struct Waiting {
    pub(crate) control: UnboundedReceiver<Box<ControlChange>>,
    pub(crate) control_waiting: Vec<Box<ControlChange>>,
    pub(crate) replication: UnboundedReceiver<Box<ReplicationChange>>,
    pub(crate) replication_waiting: Vec<Box<ReplicationChange>>,
}

impl Waiting {
    pub(crate) fn new(
        control: UnboundedReceiver<Box<ControlChange>>,
        replication: UnboundedReceiver<Box<ReplicationChange>>,
    ) -> Self {
        Waiting {
            control,
            control_waiting: Vec::new(),
            replication,
            replication_waiting: Vec::new(),
        }
    }

    /// The change to make next, of a shard in `term`, if its files are open. Those of the coordinator
    /// go first, and of these the latest term that is after the shard's: the others are of earlier
    /// terms, and hear so once they start. The election needs this member. It holds for what came in the
    /// same turn of the loop too, such as a deletion before that term.
    pub(crate) fn next(&mut self, term: Option<i64>) -> Option<ShardChange> {
        let latest = term.and_then(|term| {
            let waiting = self.control_waiting.iter().enumerate();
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

    /// Has `change` go first of its own.
    pub(crate) fn put_back(&mut self, change: ShardChange) {
        match change {
            ShardChange::Control(change) => self.control_waiting.insert(0, change),
            ShardChange::Replication(change) => self.replication_waiting.insert(0, change),
        }
    }

    /// Takes out the streams and the snapshots of the leaders that don't say their term.
    pub(crate) fn take_streams_without_term(&mut self) -> Vec<ShardChange> {
        while let Ok(change) = self.replication.try_recv() {
            self.replication_waiting.push(change);
        }
        let without_term = self.replication_waiting.extract_if(.., |change| {
            let is_stream = !matches!(**change, ReplicationChange::Truncate { .. });
            is_stream && change.term() == INVALID_TERM
        });
        without_term.map(ShardChange::Replication).collect()
    }

    /// Drops those that wait, and those that come from now on: their callers hear that the shard is
    /// closed.
    pub(crate) fn close(&mut self) {
        self.control.close();
        self.replication.close();
        while self.control.try_recv().is_ok() {}
        while self.replication.try_recv().is_ok() {}
        self.control_waiting.clear();
        self.replication_waiting.clear();
    }
}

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
        let is_for_control = waiting
            .control_waiting
            .iter()
            .any(|change| match &**change {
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
                    .replication_waiting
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
