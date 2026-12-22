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

//! TCP connections as Go's have them, for the servers and the clients of
//! gRPC and of HTTP/1.1: their options, and the traits of IO that HTTP/1.1
//! takes, over TCP or TLS.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use compio::net::TcpStream;
use compio_io::compat::AsyncStream;
use compio_tls::TlsStream;
use futures_io::{AsyncRead, AsyncWrite};
use socket2::{SockRef, TcpKeepalive};

/// The time without traffic before Go's sockets send the first TCP keep-alive
/// probe.
pub const KEEPALIVE_IDLE: Duration = Duration::from_secs(15);

/// The time between Go's TCP keep-alive probes.
pub const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);

/// The TCP keep-alive probes that go unanswered before Go's sockets fail the
/// connection.
pub const KEEPALIVE_RETRIES: u32 = 9;

/// TCP keep-alive as Go's sockets have it: a probe after 15 s without traffic,
/// then every 15 s, until 9 go unanswered and the connection fails.
pub const KEEPALIVE: TcpKeepalive = TcpKeepalive::new()
    .with_time(KEEPALIVE_IDLE)
    .with_interval(KEEPALIVE_INTERVAL)
    .with_retries(KEEPALIVE_RETRIES);

/// `endpoint`, whose connections grpc-compio dials with [`KEEPALIVE`].
pub fn dial_with_go_keepalive(
    endpoint: grpc_compio::client::Endpoint,
) -> grpc_compio::client::Endpoint {
    endpoint
        .tcp_keepalive(KEEPALIVE_IDLE)
        .tcp_keepalive_interval(KEEPALIVE_INTERVAL)
        .tcp_keepalive_retries(KEEPALIVE_RETRIES)
}

/// `server`, whose connections grpc-compio accepts with [`KEEPALIVE`].
pub fn accept_with_go_keepalive(
    server: grpc_compio::transport::Server,
) -> grpc_compio::transport::Server {
    server
        .tcp_keepalive(KEEPALIVE_IDLE)
        .tcp_keepalive_interval(KEEPALIVE_INTERVAL)
        .tcp_keepalive_retries(KEEPALIVE_RETRIES)
}

/// Sets the options that Go sets on the connections that it accepts and dials:
/// `TCP_NODELAY`, without which a small message waits for the peer's delayed
/// acknowledgement, and TCP keep-alive. As Go does, it ignores their failure:
/// the connection works without them.
pub fn set_options(stream: &TcpStream) {
    let socket = SockRef::from(stream);
    let _ = socket.set_tcp_nodelay(true);
    let _ = socket.set_tcp_keepalive(&KEEPALIVE);
}

/// A TCP connection with the traits of IO of futures, for HTTP/1.1
/// ([`crate::http1`]): compio's buffered stream.
#[derive(Debug)]
pub struct TcpIo(Pin<Box<AsyncStream<TcpStream>>>);

impl TcpIo {
    /// The buffered stream of `stream`.
    #[must_use]
    pub fn new(stream: TcpStream) -> Self {
        TcpIo(Box::pin(AsyncStream::new(stream)))
    }
}

impl AsyncRead for TcpIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        self.0.as_mut().poll_read(cx, buf)
    }
}

impl AsyncWrite for TcpIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.0.as_mut().poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.0.as_mut().poll_flush(cx)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.0.as_mut().poll_close(cx)
    }
}

/// A TLS connection over TCP, with the traits of IO of futures, for HTTP/1.1
/// ([`crate::http1`]): compio-tls's stream. A peer that closes without
/// TLS's `close_notify` ends the reads, as Go's TLS reports the end of the
/// connection.
#[derive(Debug)]
pub struct TlsIo(TlsStream<TcpStream>);

impl TlsIo {
    /// The stream of the TLS connection `stream`.
    #[must_use]
    pub fn new(stream: TlsStream<TcpStream>) -> Self {
        TlsIo(stream)
    }
}

impl AsyncRead for TlsIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        match ready!(Pin::new(&mut self.0).poll_read(cx, buf)) {
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => Poll::Ready(Ok(0)),
            read => Poll::Ready(read),
        }
    }
}

impl AsyncWrite for TlsIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_close(cx)
    }
}

#[cfg(test)]
#[path = "test/tcp.rs"]
mod tests;
