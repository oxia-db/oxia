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

//! What a shard is asked to change, by the coordinator, and by the leaders on other servers.

use oxia_async::{Promise, Resolver};
use oxia_db::{INVALID_TERM, feature};
use oxia_key::compare::Encoder;
use oxia_stream::{Replies, Requests};

use crate::error::ShardError;
use crate::{FencedHead, Leadership, NewFollower, NewTermConfig, SplitRange};

/// What the caller of a change waits for. Dropped, it tells them that the shard is closed.
pub(crate) type Answer<T> = Resolver<Result<T, ShardError>>;

/// What a shard is asked to change. Its [event loop](crate::event_loop) makes one change at a time. The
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
