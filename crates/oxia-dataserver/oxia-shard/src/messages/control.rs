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

//! What the coordinator asks a shard to change.

use oxia_db::{INVALID_TERM, feature};
use oxia_key::compare::Encoder;

use super::change::{Answer, give};
use crate::error::ShardError;
use crate::{FencedHead, Leadership, NewFollower, NewTermConfig};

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

impl ControlChange {
    /// The call that asks for it, as the server names it, for the logs.
    pub(crate) fn name(&self) -> &'static str {
        match self {
            ControlChange::NewTerm { .. } => "NewTerm",
            ControlChange::BecomeLeader { .. } => "BecomeLeader",
            ControlChange::AddFollower { .. } => "AddFollower",
            ControlChange::RemoveObserver { .. } => "RemoveObserver",
            ControlChange::Freeze { .. } => "FreezeShard",
            ControlChange::Delete { .. } => "DeleteShard",
        }
    }

    /// The term that the coordinator says, or [`INVALID_TERM`].
    pub(crate) fn term(&self) -> i64 {
        match self {
            ControlChange::NewTerm { term, .. } => term.unwrap_or(INVALID_TERM),
            ControlChange::BecomeLeader { leadership, .. } => leadership.term,
            ControlChange::AddFollower { new_follower, .. } => new_follower.term,
            ControlChange::RemoveObserver { term, .. }
            | ControlChange::Freeze { term, .. }
            | ControlChange::Delete { term, .. } => *term,
        }
    }

    /// The namespace, and the key sorting if any, that a shard whose files aren't open opens them
    /// with first. None for a change that only a leader takes.
    pub(crate) fn opens_with(&self) -> Option<(&str, Option<Encoder>)> {
        match self {
            ControlChange::NewTerm {
                namespace, config, ..
            } => {
                let key_sorting = config.as_ref().and_then(|config| config.key_sorting);
                Some((namespace, key_sorting))
            }
            ControlChange::BecomeLeader { namespace, .. }
            | ControlChange::Delete { namespace, .. } => Some((namespace, None)),
            ControlChange::AddFollower { .. }
            | ControlChange::RemoveObserver { .. }
            | ControlChange::Freeze { .. } => None,
        }
    }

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

    /// Answers with `error`, without a change, as [`give`] does.
    pub(crate) fn refuse(self, error: ShardError) -> Result<(), ShardError> {
        match self {
            ControlChange::NewTerm { answer, .. } => give(answer, Err(error)),
            ControlChange::Freeze { answer, .. } => give(answer, Err(error)),
            ControlChange::BecomeLeader { answer, .. }
            | ControlChange::AddFollower { answer, .. }
            | ControlChange::RemoveObserver { answer, .. }
            | ControlChange::Delete { answer, .. } => give(answer, Err(error)),
        }
    }
}
