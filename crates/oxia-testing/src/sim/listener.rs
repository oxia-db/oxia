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

use std::io;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, ready};

use compio::net::TcpStream;
use compio_io::compat::AsyncStream;
use futures_io::AsyncBufRead;
use oxia_common::rpc::grpc_server::Listener;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// A listener of compio's, which compio-sim simulates, where the data
/// server's own listeners are sockets of socket2's, which compio-sim 0.2
/// doesn't see: what the cores of a server of a
/// [`Cluster`](super::Cluster) accept the connections of a port from. The
/// cores share one socket, from which each accepts in turn.
#[derive(Clone, Debug)]
pub struct TcpListener {
    socket: Rc<compio::net::TcpListener>,
    address: SocketAddr,
}

impl TcpListener {
    /// Binds `address`, with a listener for each of `count` cores.
    ///
    /// # Errors
    ///
    /// The address can't be bound, as when another socket holds it.
    pub async fn bind(address: SocketAddr, count: NonZeroUsize) -> io::Result<Vec<TcpListener>> {
        let socket = compio::net::TcpListener::bind(address).await?;
        let listener = TcpListener {
            address: socket.local_addr()?,
            socket: Rc::new(socket),
        };
        Ok(vec![listener; count.get()])
    }
}

impl Listener for TcpListener {
    type Stream = TcpIo;

    fn local_addr(&self) -> SocketAddr {
        self.address
    }

    async fn accept(&self) -> io::Result<(TcpIo, SocketAddr)> {
        let (stream, peer) = self.socket.accept().await?;
        Ok((TcpIo(Box::pin(AsyncStream::new(stream))), peer))
    }

    async fn close(self) {
        // compio closes a socket only when its runtime ends, unless told to
        if let Some(socket) = Rc::into_inner(self.socket) {
            let _ = socket.close().await;
        }
    }
}

/// A connection that a [`TcpListener`] accepted, with tokio's traits of IO,
/// which h2 takes: compio's buffered stream behind a shim.
#[derive(Debug)]
pub struct TcpIo(Pin<Box<AsyncStream<TcpStream>>>);

impl AsyncRead for TcpIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let stream = &mut self.0;
        let available = ready!(stream.as_mut().poll_fill_buf(cx))?;
        let len = available.len().min(buf.remaining());
        buf.put_slice(&available[..len]);
        stream.as_mut().consume(len);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for TcpIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        futures_io::AsyncWrite::poll_write(self.0.as_mut(), cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        futures_io::AsyncWrite::poll_flush(self.0.as_mut(), cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        futures_io::AsyncWrite::poll_close(self.0.as_mut(), cx)
    }
}
