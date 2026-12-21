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
//! gRPC and of HTTP/1.1: their options, and the traits of IO that hyper
//! takes, through [`HyperIo`], over TCP or TLS.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use compio::net::TcpStream;
use compio_io::compat::AsyncStream;
use compio_tls::TlsStream;
use futures_io::AsyncBufRead;
use socket2::{SockRef, TcpKeepalive};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// The time without traffic before Go's sockets send the first TCP keep-alive
/// probe.
const KEEPALIVE_IDLE: Duration = Duration::from_secs(15);

/// The time between Go's TCP keep-alive probes.
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);

/// The TCP keep-alive probes that go unanswered before Go's sockets fail the
/// connection.
const KEEPALIVE_RETRIES: u32 = 9;

/// TCP keep-alive as Go's sockets have it: a probe after 15 s without traffic,
/// then every 15 s, until 9 go unanswered and the connection fails.
const KEEPALIVE: TcpKeepalive = TcpKeepalive::new()
    .with_time(KEEPALIVE_IDLE)
    .with_interval(KEEPALIVE_INTERVAL)
    .with_retries(KEEPALIVE_RETRIES);

/// `endpoint`, whose connections grpc-compio dials with [`KEEPALIVE`].
pub(crate) fn dial_with_go_keepalive(
    endpoint: grpc_compio::client::Endpoint,
) -> grpc_compio::client::Endpoint {
    endpoint
        .tcp_keepalive(KEEPALIVE_IDLE)
        .tcp_keepalive_interval(KEEPALIVE_INTERVAL)
        .tcp_keepalive_retries(KEEPALIVE_RETRIES)
}

/// `server`, whose connections grpc-compio accepts with [`KEEPALIVE`].
pub(crate) fn accept_with_go_keepalive(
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
pub(crate) fn set_options(stream: &TcpStream) {
    let socket = SockRef::from(stream);
    let _ = socket.set_tcp_nodelay(true);
    let _ = socket.set_tcp_keepalive(&KEEPALIVE);
}

/// A TCP connection with tokio's traits of IO, for [`HyperIo`]: compio's
/// buffered stream, behind a shim. It reads out of the stream's buffer, so
/// that the reader's buffer needs no zeroing.
#[derive(Debug)]
pub(crate) struct TcpIo(Pin<Box<AsyncStream<TcpStream>>>);

impl TcpIo {
    pub(crate) fn new(stream: TcpStream) -> Self {
        TcpIo(Box::pin(AsyncStream::new(stream)))
    }
}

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

/// A TLS connection over TCP, with tokio's traits of IO, for [`HyperIo`]:
/// compio-tls's stream, whose traits are those of futures, behind a shim. A
/// peer that closes without TLS's `close_notify` ends the reads, as Go's TLS
/// reports the end of the connection.
#[derive(Debug)]
pub(crate) struct TlsIo(TlsStream<TcpStream>);

impl TlsIo {
    pub(crate) fn new(stream: TlsStream<TcpStream>) -> Self {
        TlsIo(stream)
    }
}

impl AsyncRead for TlsIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let unfilled = buf.initialize_unfilled();
        let read = futures_io::AsyncRead::poll_read(Pin::new(&mut self.0), cx, unfilled);
        let len = match ready!(read) {
            Ok(len) => len,
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => 0,
            Err(error) => return Poll::Ready(Err(error)),
        };
        buf.advance(len);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for TlsIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        futures_io::AsyncWrite::poll_write(Pin::new(&mut self.0), cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        futures_io::AsyncWrite::poll_flush(Pin::new(&mut self.0), cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        futures_io::AsyncWrite::poll_close(Pin::new(&mut self.0), cx)
    }
}

/// The IO of a connection, with hyper's traits.
pub(crate) struct HyperIo<I>(pub(crate) I);

impl<I: AsyncRead + Unpin> hyper::rt::Read for HyperIo<I> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        mut buf: hyper::rt::ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        let mut bytes = [0; 8192];
        let len = bytes.len().min(buf.remaining());
        let mut read = ReadBuf::new(&mut bytes[..len]);
        ready!(Pin::new(&mut self.0).poll_read(cx, &mut read))?;
        buf.put_slice(read.filled());
        Poll::Ready(Ok(()))
    }
}

impl<I: AsyncWrite + Unpin> hyper::rt::Write for HyperIo<I> {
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

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests;
