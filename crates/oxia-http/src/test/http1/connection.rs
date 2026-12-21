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

use std::cell::RefCell;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use futures_io::{AsyncRead, AsyncWrite};
use oxia_rt::Runtime;

use super::*;

#[test]
fn test_connection_fill_reads_until_the_end() {
    Runtime::block_on_compio(|_| async move {
        let peer = Peer::new(b"abcde", 2);
        let mut connection = Connection::new(peer.clone());

        assert!(connection.fill().await.unwrap());
        assert_eq!(connection.buffered(), b"ab");
        connection.consume(1);
        assert!(connection.fill().await.unwrap());
        assert!(connection.fill().await.unwrap());
        assert!(!connection.fill().await.unwrap());

        assert_eq!(connection.buffered(), b"bcde");
    })
    .expect("compio starts");
}

#[test]
fn test_connection_fill_returns_the_error_of_a_read() {
    Runtime::block_on_compio(|_| async move {
        let peer = Peer::new(b"ab", 8);
        peer.end_with(End::Error);
        let mut connection = Connection::new(peer);

        assert!(connection.fill().await.unwrap());
        let error = connection.fill().await.unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::ConnectionReset);
        assert_eq!(connection.buffered(), b"ab");
    })
    .expect("compio starts");
}

#[test]
fn test_connection_write_all_writes_in_parts_and_closes() {
    Runtime::block_on_compio(|_| async move {
        let peer = Peer::new(b"", 3);
        let mut connection = Connection::new(peer.clone());

        connection.write_all(b"abcdefgh").await.unwrap();
        connection.close().await.unwrap();

        assert_eq!(peer.written(), b"abcdefgh");
        assert!(peer.is_closed());
    })
    .expect("compio starts");
}

#[test]
fn test_connection_write_all_fails_when_nothing_is_written() {
    Runtime::block_on_compio(|_| async move {
        let peer = Peer::new(b"", 0);
        let mut connection = Connection::new(peer);

        let error = connection.write_all(b"a").await.unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::WriteZero);
    })
    .expect("compio starts");
}

/// How a [`Peer`]'s reads end once its input is read.
#[derive(Debug, Clone, Copy)]
pub(in crate::http1) enum End {
    Eof,
    Error,
}

/// The other side of a connection, in memory: it gives its input `step`
/// bytes per read, then ends as told, and takes at most `step` bytes per
/// write, failing them once its writes are broken.
#[derive(Debug, Clone)]
pub(in crate::http1) struct Peer(Rc<RefCell<PeerState>>);

#[derive(Debug)]
struct PeerState {
    input: Vec<u8>,
    step: usize,
    end: End,
    written: Vec<u8>,
    closed: bool,
    broken: bool,
}

impl Peer {
    pub(in crate::http1) fn new(input: &[u8], step: usize) -> Peer {
        Peer(Rc::new(RefCell::new(PeerState {
            input: input.to_vec(),
            step,
            end: End::Eof,
            written: Vec::new(),
            closed: false,
            broken: false,
        })))
    }

    pub(in crate::http1) fn end_with(&self, end: End) {
        self.0.borrow_mut().end = end;
    }

    pub(in crate::http1) fn break_writes(&self) {
        self.0.borrow_mut().broken = true;
    }

    pub(in crate::http1) fn written(&self) -> Vec<u8> {
        self.0.borrow().written.clone()
    }

    pub(in crate::http1) fn is_closed(&self) -> bool {
        self.0.borrow().closed
    }
}

impl AsyncRead for Peer {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let mut state = self.0.borrow_mut();
        if state.input.is_empty() {
            return Poll::Ready(match state.end {
                End::Eof => Ok(0),
                End::Error => Err(io::ErrorKind::ConnectionReset.into()),
            });
        }
        let len = state.step.min(buf.len()).min(state.input.len());
        buf[..len].copy_from_slice(&state.input[..len]);
        state.input.drain(..len);
        Poll::Ready(Ok(len))
    }
}

impl AsyncWrite for Peer {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let mut state = self.0.borrow_mut();
        if state.broken {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        let len = state.step.min(buf.len());
        state.written.extend_from_slice(&buf[..len]);
        Poll::Ready(Ok(len))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.0.borrow_mut().closed = true;
        Poll::Ready(Ok(()))
    }
}
