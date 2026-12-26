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

//! The answer of a shard, which comes later.

use std::pin::Pin;
use std::task::{Context, Poll};

use crate::error::ShardError;

/// The answer of a shard to a call that it took, which comes later: a future of it.
///
/// It never hangs: it fails with [`ShardError::NotApplied`] once the term that took the call ends.
/// It borrows nothing of the shard, and dropping it doesn't take the call back.
#[derive(Debug)]
#[must_use = "the answer comes with it, and so does an error"]
pub struct Promise<T> {
    /// The offset of the entry of the call in the log.
    offset: i64,
    answer: oxia_async::Promise<Result<T, ShardError>>,
}

impl<T> Promise<T> {
    /// The promise of `answer`, to the call whose entry is at `offset` of the log.
    pub(crate) fn new(offset: i64, answer: oxia_async::Promise<Result<T, ShardError>>) -> Self {
        Promise { offset, answer }
    }

    /// The offset of the entry of the call.
    pub(crate) fn offset(&self) -> i64 {
        self.offset
    }
}

impl<T> Future for Promise<T> {
    type Output = Result<T, ShardError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let offset = self.offset;
        let answer = Pin::new(&mut self.answer).poll(cx);
        answer.map(|answer| answer.unwrap_or(Err(ShardError::NotApplied { offset })))
    }
}
