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

use std::collections::VecDeque;
use std::io::IoSlice;

use bytes::{Buf, Bytes, BytesMut};

use super::{Code, Status};

#[cfg(test)]
mod tests;

/// The length of the prefix of a message: a byte that says how it is
/// compressed, then its length, in four bytes, big-endian.
pub const PREFIX_LEN: usize = 5;

/// The largest message that a server sends: grpc-go's default, `MaxInt32`,
/// which Oxia keeps, less the prefix, so that a message with its prefix fits
/// in the most that h2 takes at once, `MaxInt32` bytes. No message of Oxia's
/// comes near either.
pub const MAX_SEND_MESSAGE_LEN: usize = i32::MAX as usize - PREFIX_LEN;

/// The prefix of a message of `len` bytes, not compressed, or, for a message
/// longer than [`MAX_SEND_MESSAGE_LEN`], a status with the code that grpc-go
/// fails the sending with: no message of Oxia's comes near it.
pub fn message_prefix(len: usize) -> Result<[u8; PREFIX_LEN], Status> {
    if len > MAX_SEND_MESSAGE_LEN {
        return Err(Status::new(
            Code::ResourceExhausted,
            format!("message of {len} bytes is over the limit of {MAX_SEND_MESSAGE_LEN} bytes"),
        ));
    }
    let len = u32::try_from(len).expect("checked: at most MAX_SEND_MESSAGE_LEN");
    let [a, b, c, d] = len.to_be_bytes();
    Ok([0, a, b, c, d])
}

/// A message after its prefix, as one buffer for h2, which doesn't copy the
/// message.
#[derive(Debug)]
pub(crate) struct Chunk {
    prefix: [u8; PREFIX_LEN],
    /// The bytes of the prefix that went out already.
    sent: usize,
    message: Bytes,
}

impl Chunk {
    /// `message` after its prefix, or the status of [`message_prefix`] for a
    /// message longer than [`MAX_SEND_MESSAGE_LEN`].
    pub(crate) fn try_new(message: Bytes) -> Result<Self, Status> {
        Ok(Chunk {
            prefix: message_prefix(message.len())?,
            sent: 0,
            message,
        })
    }

    /// No bytes, to end a stream with no message.
    pub(crate) fn end() -> Self {
        Chunk {
            prefix: [0; PREFIX_LEN],
            sent: PREFIX_LEN,
            message: Bytes::new(),
        }
    }
}

impl Buf for Chunk {
    fn remaining(&self) -> usize {
        PREFIX_LEN - self.sent + self.message.len()
    }

    fn chunk(&self) -> &[u8] {
        if self.sent < PREFIX_LEN {
            &self.prefix[self.sent..]
        } else {
            &self.message
        }
    }

    fn advance(&mut self, cnt: usize) {
        let in_prefix = cnt.min(PREFIX_LEN - self.sent);
        self.sent += in_prefix;
        self.message.advance(cnt - in_prefix);
    }

    fn chunks_vectored<'a>(&'a self, dst: &mut [IoSlice<'a>]) -> usize {
        let parts = [&self.prefix[self.sent..], &self.message[..]];
        let parts = parts.into_iter().filter(|part| !part.is_empty());
        dst.iter_mut()
            .zip(parts)
            .map(|(slot, part)| *slot = IoSlice::new(part))
            .count()
    }
}

/// Takes the messages of a stream out of the bytes that arrive for it, as
/// grpc-go's server reads them.
///
/// A message that arrives in one chunk is taken without a copy, as a part of
/// that chunk. One that spans chunks is copied into a buffer of its own.
#[derive(Debug)]
pub struct MessageDeframer {
    /// The chunks that arrived and aren't taken yet: the first one in part.
    chunks: VecDeque<Bytes>,
    /// The bytes in `chunks`.
    buffered: usize,
    /// The longest message that it takes.
    max_len: usize,
}

impl MessageDeframer {
    /// A deframer of the messages of a stream, which refuses a message longer
    /// than `max_len`.
    #[must_use]
    pub fn new(max_len: usize) -> Self {
        Self {
            chunks: VecDeque::new(),
            buffered: 0,
            max_len,
        }
    }

    /// Adds the bytes that arrived next.
    pub fn push(&mut self, chunk: Bytes) {
        if !chunk.is_empty() {
            self.buffered += chunk.len();
            self.chunks.push_back(chunk);
        }
    }

    /// The bytes that arrived and aren't taken yet.
    #[must_use]
    pub fn buffered(&self) -> usize {
        self.buffered
    }

    /// The length of the next message with its prefix, once its prefix has
    /// arrived, whether or not the message is longer than the limit.
    #[must_use]
    pub fn next_len(&self) -> Option<usize> {
        let [_, a, b, c, d] = self.prefix()?;
        Some(PREFIX_LEN + u32::from_be_bytes([a, b, c, d]) as usize)
    }

    /// The next message, once it has arrived whole, and None until then.
    ///
    /// The failures come with grpc-go's codes, at the points where grpc-go
    /// fails. A message longer than the limit fails with `ResourceExhausted`
    /// as soon as its prefix arrives. A compressed one fails with `Internal`
    /// once it has arrived whole: grpc-go's server has no compressor, so it
    /// refuses a call that names an encoding when the call starts, and a
    /// compressed message on a call that names none is an error. After an
    /// error, the stream is to be ended: the deframer is left as it was.
    pub fn take_message(&mut self) -> Result<Option<Bytes>, Status> {
        let Some([format, a, b, c, d]) = self.prefix() else {
            return Ok(None);
        };
        let len = u32::from_be_bytes([a, b, c, d]) as usize;
        if len > self.max_len {
            return Err(Status::new(
                Code::ResourceExhausted,
                format!(
                    "message of {len} bytes is over the limit of {} bytes",
                    self.max_len
                ),
            ));
        }
        if self.buffered < PREFIX_LEN + len {
            return Ok(None);
        }
        match format {
            0 => {}
            1 => {
                return Err(Status::new(
                    Code::Internal,
                    "compressed message on a call with no encoding",
                ));
            }
            format => {
                return Err(Status::new(
                    Code::Internal,
                    format!("unknown message format {format}"),
                ));
            }
        }
        self.skip(PREFIX_LEN);
        Ok(Some(self.take(len)))
    }

    /// The prefix of the next message, once it has arrived.
    fn prefix(&self) -> Option<[u8; PREFIX_LEN]> {
        if self.buffered < PREFIX_LEN {
            return None;
        }
        let mut prefix = [0; PREFIX_LEN];
        let mut filled = 0;
        for chunk in &self.chunks {
            let n = (PREFIX_LEN - filled).min(chunk.len());
            prefix[filled..filled + n].copy_from_slice(&chunk[..n]);
            filled += n;
            if filled == PREFIX_LEN {
                break;
            }
        }
        Some(prefix)
    }

    /// Drops the next `len` bytes, which have arrived.
    fn skip(&mut self, mut len: usize) {
        self.buffered -= len;
        while len > 0 {
            let first = &mut self.chunks[0];
            if first.len() > len {
                first.advance(len);
                return;
            }
            len -= first.len();
            self.chunks.pop_front();
        }
    }

    /// Takes the next `len` bytes, which have arrived.
    fn take(&mut self, len: usize) -> Bytes {
        if len == 0 {
            return Bytes::new();
        }
        self.buffered -= len;
        let first = &mut self.chunks[0];
        if first.len() > len {
            return first.split_to(len);
        }
        if first.len() == len {
            return self.chunks.pop_front().expect("checked: a first chunk");
        }
        let mut taken = BytesMut::with_capacity(len);
        while taken.len() < len {
            let first = &mut self.chunks[0];
            let n = (len - taken.len()).min(first.len());
            taken.extend_from_slice(&first[..n]);
            if n == first.len() {
                self.chunks.pop_front();
            } else {
                first.advance(n);
            }
        }
        taken.freeze()
    }
}
