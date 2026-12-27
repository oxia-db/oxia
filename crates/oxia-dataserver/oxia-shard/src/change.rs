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

//! What a shard is asked to change.

use oxia_async::{Promise, Resolver, promise};
use oxia_db::{INVALID_TERM, feature};
use oxia_key::compare::Encoder;
use oxia_stream::{Replies, Requests};

use crate::error::ShardError;
use crate::{FencedHead, Leadership, NewFollower, NewTermConfig, SplitRange};

// The call of each change, in their order, as the server names it, for the logs
pub(crate) const NEW_TERM: &str = "NewTerm";
pub(crate) const BECOME_LEADER: &str = "BecomeLeader";
pub(crate) const TRUNCATE: &str = "Truncate";
pub(crate) const REPLICATE: &str = "Replicate";
pub(crate) const SEND_SNAPSHOT: &str = "SendSnapshot";
pub(crate) const ADD_FOLLOWER: &str = "AddFollower";
pub(crate) const REMOVE_OBSERVER: &str = "RemoveObserver";
pub(crate) const FREEZE_SHARD: &str = "FreezeShard";
pub(crate) const DELETE_SHARD: &str = "DeleteShard";

/// What the coordinator, or a leader on another server, asks a shard to change. Its
/// [event loop](crate::event_loop) makes one at a time, in the order in which they come. The reads, the
/// writes and the status change no state, and never go through the loop.
pub(crate) enum ShardChange {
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

/// A stream of the leader of a shard: what it sends, and the replies to it.
#[derive(Debug)]
pub(crate) struct Stream {
    pub(crate) requests: Requests,
    pub(crate) replies: Replies,
}

/// What gives the answer to a change to its caller. Dropped without one, it tells them that the
/// shard is closed.
pub(crate) struct Answer<T> {
    /// The call, as the server names it, with its shard and its term.
    call: &'static str,
    shard: i64,
    term: i64,
    resolver: Resolver<Result<T, ShardError>>,
}

impl<T> Answer<T> {
    /// What gives the answer of `call`, for `shard` in `term`, and the promise of it.
    pub(crate) fn new(
        call: &'static str,
        shard: i64,
        term: i64,
    ) -> (Self, Promise<Result<T, ShardError>>) {
        let (resolver, answered) = promise();
        let answer = Answer {
            call,
            shard,
            term,
            resolver,
        };
        (answer, answered)
    }

    /// Gives `result` to the caller, who logs a failure. This logs it if they are gone: the change
    /// went on without them, and nobody else would hear of it.
    pub(crate) fn resolve(self, result: Result<T, ShardError>) {
        if let Err(Err(error)) = self.resolver.try_resolve(result) {
            tracing::warn!(shard = self.shard, term = self.term, %error, "{} failed", self.call);
        }
    }

    /// Waits until the caller is gone.
    pub(crate) async fn abandoned(&mut self) {
        self.resolver.abandoned().await;
    }
}

impl ShardChange {
    /// The term that the caller says, or [`INVALID_TERM`].
    pub(crate) fn term(&self) -> i64 {
        match self {
            ShardChange::BecomeLeader { leadership, .. } => leadership.term,
            ShardChange::AddFollower { new_follower, .. } => new_follower.term,
            ShardChange::NewTerm { term, .. } => term.unwrap_or(INVALID_TERM),
            ShardChange::Truncate { term, .. }
            | ShardChange::Replicate { term, .. }
            | ShardChange::InstallSnapshot { term, .. }
            | ShardChange::RemoveObserver { term, .. }
            | ShardChange::Freeze { term, .. }
            | ShardChange::Delete { term, .. } => *term,
        }
    }

    /// The term that it fences the shard in, if it is after `term`, and if this binary supports the
    /// features that it pins: the shard refuses it otherwise.
    pub(crate) fn new_term_after(&self, term: i64) -> Option<i64> {
        let ShardChange::NewTerm {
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

    /// The namespace, and the key sorting if any, that a shard whose files aren't open opens them
    /// with first. None for a change that only a leader takes.
    pub(crate) fn opens_with(&self) -> Option<(&str, Option<Encoder>)> {
        match self {
            ShardChange::NewTerm {
                namespace, config, ..
            } => {
                let key_sorting = config.as_ref().and_then(|config| config.key_sorting);
                Some((namespace, key_sorting))
            }
            ShardChange::BecomeLeader { namespace, .. }
            | ShardChange::Truncate { namespace, .. }
            | ShardChange::Replicate { namespace, .. }
            | ShardChange::InstallSnapshot { namespace, .. }
            | ShardChange::Delete { namespace, .. } => Some((namespace, None)),
            ShardChange::AddFollower { .. }
            | ShardChange::RemoveObserver { .. }
            | ShardChange::Freeze { .. } => None,
        }
    }

    /// Answers with `error`, without a change.
    pub(crate) fn refuse(self, error: ShardError) {
        match self {
            ShardChange::NewTerm { answer, .. } => answer.resolve(Err(error)),
            ShardChange::Replicate { answer, .. } => answer.resolve(Err(error)),
            ShardChange::Truncate { answer, .. } | ShardChange::Freeze { answer, .. } => {
                answer.resolve(Err(error))
            }
            ShardChange::BecomeLeader { answer, .. }
            | ShardChange::InstallSnapshot { answer, .. }
            | ShardChange::AddFollower { answer, .. }
            | ShardChange::RemoveObserver { answer, .. }
            | ShardChange::Delete { answer, .. } => answer.resolve(Err(error)),
        }
    }
}
