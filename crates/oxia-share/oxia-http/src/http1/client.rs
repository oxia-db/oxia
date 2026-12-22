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

use futures_io::{AsyncRead, AsyncWrite};
use http::StatusCode;
use httparse::{EMPTY_HEADER, Header, Status};

use super::connection::{MAX_HEAD_SIZE, MAX_HEADERS};
use super::{Connection, Error};

/// How the body of a response ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Framing {
    Length(usize),
    Chunked,
    Close,
}

/// Gets `path` of `authority` on `io`, a new connection, which it closes:
/// the body of a `200 OK` response, of at most `max_body` bytes, as
/// `Content-Length`, chunks or the end of the connection delimit it.
pub async fn get<I>(
    io: I,
    authority: &str,
    path: &str,
    accept: &str,
    max_body: usize,
) -> Result<Vec<u8>, Error>
where
    I: AsyncRead + AsyncWrite + Unpin,
{
    let mut connection = Connection::new(io);
    let request = format!(
        "GET {path} HTTP/1.1\r\nhost: {authority}\r\nuser-agent: oxia\r\naccept: {accept}\r\n\
         connection: close\r\n\r\n"
    );
    connection.write_all(request.as_bytes()).await?;
    let framing = read_head(&mut connection).await?;
    let body = match framing {
        Framing::Length(len) if len > max_body => return Err(Error::LengthLimitExceeded),
        Framing::Length(len) => read_exact(&mut connection, len).await?,
        Framing::Chunked => read_chunks(&mut connection, max_body).await?,
        Framing::Close => read_to_end(&mut connection, max_body).await?,
    };
    let _ = connection.close().await;
    Ok(body)
}

/// Reads the head of the final response, past any `1xx`, and how its body
/// ends, if its status is `200 OK`.
async fn read_head<I>(connection: &mut Connection<I>) -> Result<Framing, Error>
where
    I: AsyncRead + AsyncWrite + Unpin,
{
    loop {
        let mut headers = [EMPTY_HEADER; MAX_HEADERS];
        let mut response = httparse::Response::new(&mut headers);
        if let Status::Complete(len) = response.parse(connection.buffered())? {
            let code = response.code.unwrap_or_default();
            let status =
                StatusCode::from_u16(code).map_err(|_| Error::Invalid("invalid status"))?;
            let framing = framing(response.headers);
            connection.consume(len);
            if status.is_informational() {
                continue;
            }
            if status != StatusCode::OK {
                return Err(Error::UnexpectedStatus(status));
            }
            return framing;
        }
        if connection.buffered().len() > MAX_HEAD_SIZE {
            return Err(Error::HeadTooLarge);
        }
        if !connection.fill().await? {
            eprintln!(
                "DIAG client: EOF in head after {:?}",
                String::from_utf8_lossy(connection.buffered())
            );
            return Err(Error::ConnectionClosed);
        }
    }
}

/// How the body with `headers` ends: chunked if its last transfer coding is
/// `chunked`, else by its `Content-Length`, else by the end of the connection.
fn framing(headers: &[Header<'_>]) -> Result<Framing, Error> {
    let values = |name: &'static str| {
        headers
            .iter()
            .filter(move |header| header.name.eq_ignore_ascii_case(name))
            .map(|header| {
                std::str::from_utf8(header.value)
                    .map_err(|_| Error::Invalid("invalid header value"))
            })
    };
    if let Some(codings) = values("transfer-encoding").next_back() {
        let chunked = codings?
            .rsplit(',')
            .next()
            .is_some_and(|coding| coding.trim().eq_ignore_ascii_case("chunked"));
        return Ok(if chunked {
            Framing::Chunked
        } else {
            Framing::Close
        });
    }
    let mut length = None;
    for value in values("content-length") {
        let value: usize = value?
            .trim()
            .parse()
            .map_err(|_| Error::Invalid("invalid content-length"))?;
        if length.is_some_and(|length| length != value) {
            return Err(Error::Invalid("conflicting content-length"));
        }
        length = Some(value);
    }
    Ok(length.map_or(Framing::Close, Framing::Length))
}

async fn read_exact<I>(connection: &mut Connection<I>, len: usize) -> Result<Vec<u8>, Error>
where
    I: AsyncRead + AsyncWrite + Unpin,
{
    while connection.buffered().len() < len {
        if !connection.fill().await? {
            eprintln!(
                "DIAG client: EOF in body after {:?}",
                String::from_utf8_lossy(connection.buffered())
            );
            return Err(Error::ConnectionClosed);
        }
    }
    let body = connection.buffered()[..len].to_vec();
    connection.consume(len);
    Ok(body)
}

async fn read_to_end<I>(connection: &mut Connection<I>, max_body: usize) -> Result<Vec<u8>, Error>
where
    I: AsyncRead + AsyncWrite + Unpin,
{
    loop {
        if connection.buffered().len() > max_body {
            return Err(Error::LengthLimitExceeded);
        }
        if !connection.fill().await? {
            return Ok(connection.buffered().to_vec());
        }
    }
}

/// Reads a chunked body, and drops its trailers.
async fn read_chunks<I>(connection: &mut Connection<I>, max_body: usize) -> Result<Vec<u8>, Error>
where
    I: AsyncRead + AsyncWrite + Unpin,
{
    let mut body = Vec::new();
    loop {
        let (len, size) = match httparse::parse_chunk_size(connection.buffered()) {
            Ok(Status::Complete(parsed)) => parsed,
            Ok(Status::Partial) => {
                if !connection.fill().await? {
                    return Err(Error::ConnectionClosed);
                }
                continue;
            }
            Err(_) => return Err(Error::Invalid("invalid chunk size")),
        };
        connection.consume(len);
        // A size past usize, on a target of 32 bits, is past any limit too
        let size = usize::try_from(size).unwrap_or(usize::MAX);
        if size == 0 {
            return Ok(body);
        }
        if body.len().saturating_add(size) > max_body {
            return Err(Error::LengthLimitExceeded);
        }
        let chunk = read_exact(connection, size + 2).await?;
        if !chunk.ends_with(b"\r\n") {
            return Err(Error::Invalid("invalid chunk"));
        }
        body.extend_from_slice(&chunk[..size]);
    }
}

#[cfg(test)]
#[path = "../test/http1/client.rs"]
mod tests;
