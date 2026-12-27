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

//! The answer of a shard to a write, which comes later.

use std::pin::Pin;
use std::task::{Context, Poll};

use oxia_proto::io::oxia::proto::v1::WriteResponse;

use crate::error::ShardError;

/// The answer to a write that the leader of a shard took, which comes later: a
/// future of it.
///
/// It never hangs, and fails with:
///
/// - [`ShardError::WriteRejected`]: the write was rejected, and applied with no effect.
/// - [`ShardError::EntryNotApplied`]: the term ended before the write was applied, as no majority held
///   its entry, or as it or one before it kept failing to apply; or nobody has the write any more, as
///   what had it panicked. It is in the log: the next leader decides.
/// - [`ShardError::LogRewound`]: an append before it failed, and the log dropped it.
/// - Those of the log.
///
/// It borrows nothing of the shard, and dropping it doesn't take the write back.
#[derive(Debug)]
#[must_use = "the answer comes with it, and so does an error"]
pub struct Promise<T> {
    /// The offset of the entry of the write.
    offset: i64,
    committed: oxia_async::Promise<Result<Committed, ShardError>>,
    /// What the answer is, of what the write did.
    answer: fn(Committed) -> T,
}

/// What a write did, once a majority holds its entry, and it is applied.
#[derive(Debug, PartialEq)]
pub(crate) struct Committed {
    /// The offset of its entry in the log.
    pub(crate) offset: i64,
    pub(crate) response: WriteResponse,
}

impl Promise<Committed> {
    /// The promise of the write whose entry is at `offset`, which `committed` keeps.
    pub(crate) fn new(
        offset: i64,
        committed: oxia_async::Promise<Result<Committed, ShardError>>,
    ) -> Self {
        Promise {
            offset,
            committed,
            answer: |committed| committed,
        }
    }

    /// The same promise, for a client: of the response alone.
    pub(crate) fn response(self) -> Promise<WriteResponse> {
        Promise {
            offset: self.offset,
            committed: self.committed,
            answer: |committed| committed.response,
        }
    }
}

impl<T> Future for Promise<T> {
    type Output = Result<T, ShardError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let committed = Pin::new(&mut self.committed).poll(cx);
        // The write was dropped before it was applied
        let offset = self.offset;
        let committed = committed.map(|c| c.unwrap_or(Err(ShardError::EntryNotApplied { offset })));
        committed.map_ok(self.answer)
    }
}

#[cfg(test)]
#[path = "../../../test/state/leader/quorum/promise.rs"]
mod tests;
