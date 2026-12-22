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

use std::future::poll_fn;
use std::io;
use std::pin::Pin;

use futures_io::{AsyncRead, AsyncWrite};

/// The size of each read.
const READ_SIZE: usize = 8192;

/// The largest head of a message that is read.
pub const MAX_HEAD_SIZE: usize = 64 << 10;

/// The most headers that a message may have.
pub const MAX_HEADERS: usize = 64;

/// A connection, with the bytes read from it that are not consumed yet.
#[derive(Debug)]
pub struct Connection<I> {
    io: I,
    buffered: Vec<u8>,
}

impl<I: AsyncRead + AsyncWrite + Unpin> Connection<I> {
    /// A connection over `io`, with nothing read yet.
    pub fn new(io: I) -> Self {
        Connection {
            io,
            buffered: Vec::new(),
        }
    }

    /// The bytes read and not consumed.
    pub fn buffered(&self) -> &[u8] {
        &self.buffered
    }

    /// Drops the first `len` bytes of [`Self::buffered`].
    pub fn consume(&mut self, len: usize) {
        self.buffered.drain(..len);
    }

    /// Reads more bytes into [`Self::buffered`]: false at the end of the
    /// connection.
    pub async fn fill(&mut self) -> io::Result<bool> {
        let start = self.buffered.len();
        self.buffered.resize(start + READ_SIZE, 0);
        let (io, unfilled) = (&mut self.io, &mut self.buffered[start..]);
        let read = poll_fn(|cx| Pin::new(&mut *io).poll_read(cx, unfilled)).await;
        let len = read.as_ref().map_or(0, |len| *len);
        self.buffered.truncate(start + len);
        Ok(read? > 0)
    }

    /// Writes all of `bytes`, and flushes them.
    pub async fn write_all(&mut self, mut bytes: &[u8]) -> io::Result<()> {
        let io = &mut self.io;
        while !bytes.is_empty() {
            let len = poll_fn(|cx| Pin::new(&mut *io).poll_write(cx, bytes)).await?;
            if len == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            bytes = &bytes[len..];
        }
        poll_fn(|cx| Pin::new(&mut *io).poll_flush(cx)).await
    }

    /// Closes the writing side, as TLS's `close_notify` does on TLS.
    pub async fn close(&mut self) -> io::Result<()> {
        let io = &mut self.io;
        poll_fn(|cx| Pin::new(&mut *io).poll_close(cx)).await
    }
}

#[cfg(test)]
#[path = "../test/http1/connection.rs"]
pub(in crate::http1) mod tests;
