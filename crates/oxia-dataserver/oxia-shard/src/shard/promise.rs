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

use super::Role;
use crate::error::ShardError;

/// The answer to a write that a [`ShardWriter`](crate::ShardWriter) took, which comes later: a
/// future of it.
///
/// It never hangs: once the term that took the write ends, it fails with
/// [`ShardError::NotApplied`] if the write is in the log, whose next leader decides, and with
/// [`ShardError::NotLeader`] if nobody has it. It borrows nothing of the shard, and dropping it
/// doesn't take the write back.
#[derive(Debug)]
#[must_use = "the answer comes with it, and so does an error"]
pub struct Promise<T> {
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
    /// The promise that `committed` keeps.
    pub(crate) fn new(committed: oxia_async::Promise<Result<Committed, ShardError>>) -> Self {
        Promise {
            committed,
            answer: |committed| committed,
        }
    }

    /// The same promise, for a client: of the response alone.
    pub(crate) fn response(self) -> Promise<WriteResponse> {
        Promise {
            committed: self.committed,
            answer: |committed| committed.response,
        }
    }
}

impl<T> Future for Promise<T> {
    type Output = Result<T, ShardError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let committed = Pin::new(&mut self.committed).poll(cx);
        // Whoever has the entry of a write tells what becomes of it: this one got none
        let role = Role::Leader;
        let committed = committed.map(|c| c.unwrap_or(Err(ShardError::NotLeader { role })));
        committed.map_ok(self.answer)
    }
}

#[cfg(test)]
#[path = "../test/shard/promise.rs"]
mod tests;
