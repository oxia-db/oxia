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
use http::{StatusCode, Uri};
use httparse::{EMPTY_HEADER, Header, Status};

use super::connection::{MAX_HEAD_SIZE, MAX_HEADERS};
use super::{Connection, Error};

/// The answer to a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Response {
    /// The status of the answer.
    pub status: StatusCode,
    /// The value of its `Content-Type` header.
    pub content_type: &'static str,
    /// Its body.
    pub body: Vec<u8>,
}

/// What the server reads of a request.
#[derive(Debug)]
struct Request {
    is_head: bool,
    path: String,
    /// Whether the connection serves another request after this one: not after
    /// HTTP/1.0 without `keep-alive`, `Connection: close`, or a request with a
    /// body, which the server doesn't read.
    keep_alive: bool,
    is_http_1_0: bool,
}

/// Serves the requests of `io` with `handle`, which gets a request's path, until
/// the client closes the connection or a request asks to close it. A request
/// that isn't valid HTTP/1.x is answered with `400 Bad Request`, and one whose head is
/// larger than 64 KiB with `431 Request Header Fields Too Large`, before the
/// connection is closed with the error.
pub async fn serve_connection<I>(io: I, handle: impl Fn(&str) -> Response) -> Result<(), Error>
where
    I: AsyncRead + AsyncWrite + Unpin,
{
    let mut connection = Connection::new(io);
    loop {
        let request = match read_request(&mut connection).await {
            Ok(Some(request)) => request,
            Ok(None) => return Ok(()),
            Err(error) => {
                let status = match error {
                    Error::HeadTooLarge => StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE,
                    Error::Io(_) | Error::ConnectionClosed => return Err(error),
                    _ => StatusCode::BAD_REQUEST,
                };
                let response = Response {
                    status,
                    content_type: "text/plain; charset=utf-8",
                    body: Vec::new(),
                };
                let head = head(&response, Some("close"));
                connection.write_all(head.as_bytes()).await?;
                connection.close().await?;
                return Err(error);
            }
        };
        let response = handle(&request.path);
        let connection_header = match (request.keep_alive, request.is_http_1_0) {
            (false, _) => Some("close"),
            (true, true) => Some("keep-alive"),
            (true, false) => None,
        };
        let mut bytes = head(&response, connection_header).into_bytes();
        if !request.is_head {
            bytes.extend_from_slice(&response.body);
        }
        connection.write_all(&bytes).await?;
        if !request.keep_alive {
            connection.close().await?;
            return Ok(());
        }
    }
}

/// The next request of `connection`, or none if it ends before one starts.
async fn read_request<I>(connection: &mut Connection<I>) -> Result<Option<Request>, Error>
where
    I: AsyncRead + AsyncWrite + Unpin,
{
    loop {
        let mut headers = [EMPTY_HEADER; MAX_HEADERS];
        let mut request = httparse::Request::new(&mut headers);
        if let Status::Complete(len) = request.parse(connection.buffered())? {
            let request = Request {
                is_head: request.method == Some("HEAD"),
                path: path(request.path.unwrap_or_default())?,
                keep_alive: keep_alive(request.version.unwrap_or_default(), request.headers),
                is_http_1_0: request.version == Some(0),
            };
            connection.consume(len);
            return Ok(Some(request));
        }
        if connection.buffered().len() > MAX_HEAD_SIZE {
            return Err(Error::HeadTooLarge);
        }
        if !connection.fill().await? {
            if connection.buffered().is_empty() {
                return Ok(None);
            }
            return Err(Error::ConnectionClosed);
        }
    }
}

/// The path of a request's target, in origin form (`/metrics?a`) or absolute
/// form (`http://host/metrics`), without its query.
fn path(target: &str) -> Result<String, Error> {
    let uri: Uri = target
        .parse()
        .map_err(|_| Error::Invalid("invalid request target"))?;
    Ok(uri.path().to_owned())
}

/// Whether a request of HTTP/1.`version` with `headers` lets the connection
/// serve another one.
fn keep_alive(version: u8, headers: &[Header<'_>]) -> bool {
    let has_token = |token: &str| {
        headers
            .iter()
            .filter(|header| header.name.eq_ignore_ascii_case("connection"))
            .filter_map(|header| std::str::from_utf8(header.value).ok())
            .flat_map(|value| value.split(','))
            .any(|value| value.trim().eq_ignore_ascii_case(token))
    };
    let has_body = headers.iter().any(|header| {
        header.name.eq_ignore_ascii_case("transfer-encoding")
            || header.name.eq_ignore_ascii_case("content-length")
                && header.value.trim_ascii() != b"0"
    });
    let wanted = match version {
        0 => has_token("keep-alive"),
        _ => !has_token("close"),
    };
    wanted && !has_body
}

/// The head of `response`, with `connection` as its `Connection` header, if
/// any.
fn head(response: &Response, connection: Option<&str>) -> String {
    let connection = connection.map_or(String::new(), |value| format!("connection: {value}\r\n"));
    format!(
        "HTTP/1.1 {} {}\r\ncontent-type: {}\r\ncontent-length: {}\r\n{connection}\r\n",
        response.status.as_str(),
        response.status.canonical_reason().unwrap_or_default(),
        response.content_type,
        response.body.len(),
    )
}

#[cfg(test)]
#[path = "../test/http1/server.rs"]
mod tests;
