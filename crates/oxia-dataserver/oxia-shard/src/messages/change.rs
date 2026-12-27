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

//! What a shard is asked to change, by whoever asks, and the answer to it.

use oxia_async::Resolver;
use oxia_key::compare::Encoder;

use super::{ControlChange, ReplicationChange};
use crate::error::ShardError;

/// What a shard is asked to change. The control loop of the [`Shard`](crate::Shard) makes one change at a
/// time.
pub(crate) enum ShardChange {
    Control(Box<ControlChange>),
    Replication(Box<ReplicationChange>),
}

impl ShardChange {
    /// The call that asks for it, as the server names it, for the logs.
    pub(crate) fn name(&self) -> &'static str {
        match self {
            ShardChange::Control(change) => change.name(),
            ShardChange::Replication(change) => change.name(),
        }
    }

    /// The term that the caller says, or [`INVALID_TERM`](oxia_db::INVALID_TERM).
    pub(crate) fn term(&self) -> i64 {
        match self {
            ShardChange::Control(change) => change.term(),
            ShardChange::Replication(change) => change.term(),
        }
    }

    /// Whether a shard whose files aren't open opens them for it. Not for a change that only a leader
    /// takes.
    pub(crate) fn opens_files(&self) -> bool {
        match self {
            ShardChange::Control(change) => change.opens_files(),
            ShardChange::Replication(_) => true,
        }
    }

    /// The key sorting that it has the files open with, if it has one.
    pub(crate) fn key_sorting(&self) -> Option<Encoder> {
        match self {
            ShardChange::Control(change) => change.key_sorting(),
            ShardChange::Replication(_) => None,
        }
    }

    /// Answers with `error`, without a change, as [`give`] does.
    pub(crate) fn refuse(self, error: ShardError) -> Result<(), ShardError> {
        match self {
            ShardChange::Control(change) => change.refuse(error),
            ShardChange::Replication(change) => change.refuse(error),
        }
    }
}

/// What the caller of a change waits for. Dropped, it tells them that the shard is closed.
pub(crate) type Answer<T> = Resolver<Result<T, ShardError>>;

/// Gives `result` to the caller of a change, who logs a failure. The error if they are gone: the change
/// went on without them, and nobody else hears of it.
pub(crate) fn give<T>(answer: Answer<T>, result: Result<T, ShardError>) -> Result<(), ShardError> {
    match answer.try_resolve(result) {
        Err(Err(unheard)) => Err(unheard),
        _ => Ok(()),
    }
}
