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

//! The messages of a read.

use std::mem;

use buffa::encoding::varint_len;
use buffa::types::put_len_delimited_header;
use buffa::{Message, SizeCache};
use oxia_shard::error::ShardError;

use super::ReplySink;

/// The replies of a read: messages of type `M`, each with the results that come until it is
/// full. The results are the field 1 of the message, which they are encoded into as they
/// come: building the message first would take a copy of each of them (D39).
#[derive(Debug)]
pub(crate) struct Batches<'a, S, M> {
    replies: &'a S,
    /// What each message has beside its results.
    rest: M,
    /// How many bytes of results fill a message, or how many results.
    max_bytes: usize,
    max_results: usize,
    /// The encoding of the results of the next message, how many there are, and of how many
    /// bytes.
    message: Vec<u8>,
    results: usize,
    bytes: usize,
    /// The length of the last message sent, if any.
    last_len: Option<usize>,
}

impl<'a, S: ReplySink, M: Message> Batches<'a, S, M> {
    /// The batches sent to `replies`, each with `rest` beside its results, which `max_bytes`
    /// of them fill.
    pub(crate) fn new(replies: &'a S, rest: M, max_bytes: usize) -> Self {
        Batches {
            replies,
            rest,
            max_bytes,
            max_results: usize::MAX,
            message: Vec::new(),
            results: 0,
            bytes: 0,
            last_len: None,
        }
    }

    /// The same, which `max_results` results fill too.
    pub(crate) fn max_results(self, max_results: usize) -> Self {
        Batches {
            max_results,
            ..self
        }
    }

    /// Adds `result`, which counts for `bytes`.
    ///
    /// # Errors
    ///
    /// [`ShardError::Cancelled`] once the client is gone.
    pub(crate) async fn push(
        &mut self,
        result: &impl Message,
        bytes: usize,
    ) -> Result<(), ShardError> {
        let mut sizes = SizeCache::new();
        let len = result.compute_size(&mut sizes);
        self.push_header(len as usize);
        result.write_to(&mut sizes, &mut self.message);
        self.count(bytes).await
    }

    /// Adds `result`, as [`push`](Self::push) does, for the messages whose results are bytes.
    pub(crate) async fn push_bytes(
        &mut self,
        result: &[u8],
        bytes: usize,
    ) -> Result<(), ShardError> {
        self.push_header(result.len());
        self.message.extend_from_slice(result);
        self.count(bytes).await
    }

    /// Sends the results that are left. Without any result at all, it sends what the messages
    /// have beside them, if anything.
    ///
    /// # Errors
    ///
    /// [`ShardError::Cancelled`] once the client is gone.
    pub(crate) async fn finish(mut self) -> Result<(), ShardError> {
        let said = self.last_len.is_some() || self.rest.encoded_len() == 0;
        if self.message.is_empty() && said {
            return Ok(());
        }
        self.send().await
    }

    /// Appends the header of a result, with room for the `len` bytes that come after it.
    ///
    /// A message leaves with its buffer. The first result of the next one takes another, with
    /// the length of the last message and an eighth more: enough for a message that is a
    /// little longer.
    fn push_header(&mut self, len: usize) {
        let room = match self.last_len {
            Some(last_len) if self.message.is_empty() => last_len + last_len / 8,
            _ => 0,
        };
        let size = 1 + varint_len(len as u64) + len;
        self.message.reserve(size.max(room));
        put_len_delimited_header(1, len as u64, &mut self.message);
    }

    async fn count(&mut self, bytes: usize) -> Result<(), ShardError> {
        self.results += 1;
        self.bytes += bytes;
        if self.results < self.max_results && self.bytes < self.max_bytes {
            return Ok(());
        }
        self.send().await
    }

    async fn send(&mut self) -> Result<(), ShardError> {
        self.rest.encode(&mut self.message);
        self.last_len = Some(self.message.len());
        (self.results, self.bytes) = (0, 0);
        self.replies.send(mem::take(&mut self.message)).await
    }
}
