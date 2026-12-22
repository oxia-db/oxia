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

use oxia_rt::Runtime;

use super::*;
use crate::http1::connection::tests::{End, Peer};

#[test]
fn test_serve_connection_keeps_the_connection_alive() {
    Runtime::block_on_compio(|_| async move {
        let peer = Peer::new(
            b"GET /a HTTP/1.1\r\nhost: h\r\n\r\nGET /b?q=1 HTTP/1.1\r\nhost: h\r\n\r\n",
            8192,
        );

        serve_connection(peer.clone(), echo).await.unwrap();

        assert_eq!(
            text(&peer),
            format!("{}{}", ok("/a", false), ok("/b", false))
        );
        assert!(!peer.is_closed());
    })
    .expect("compio starts");
}

#[test]
fn test_serve_connection_reads_a_request_in_parts() {
    Runtime::block_on_compio(|_| async move {
        let peer = Peer::new(b"GET /a HTTP/1.1\r\nhost: h\r\n\r\n", 1);

        serve_connection(peer.clone(), echo).await.unwrap();

        assert_eq!(text(&peer), ok("/a", false));
    })
    .expect("compio starts");
}

#[test]
fn test_serve_connection_answers_head_without_the_body() {
    Runtime::block_on_compio(|_| async move {
        let peer = Peer::new(b"HEAD /abc HTTP/1.1\r\n\r\n", 8192);

        serve_connection(peer.clone(), echo).await.unwrap();

        let response = ok("/abc", false);
        assert_eq!(text(&peer), response.trim_end_matches("/abc"));
    })
    .expect("compio starts");
}

#[test]
fn test_serve_connection_closes_when_the_request_asks() {
    let cases: [&[u8]; 5] = [
        b"GET /a HTTP/1.1\r\nConnection: Upgrade, close\r\n\r\nGET /b HTTP/1.1\r\n\r\n",
        b"GET /a HTTP/1.0\r\n\r\nGET /b HTTP/1.1\r\n\r\n",
        b"GET /a HTTP/1.1\r\ncontent-length: 1\r\n\r\nxGET /b HTTP/1.1\r\n\r\n",
        b"GET /a HTTP/1.1\r\ntransfer-encoding: chunked\r\n\r\n0\r\n\r\n",
        b"GET http://h/a HTTP/1.1\r\nconnection: close\r\n\r\n",
    ];
    for request in cases {
        Runtime::block_on_compio(|_| async move {
            let peer = Peer::new(request, 8192);

            serve_connection(peer.clone(), echo).await.unwrap();

            assert_eq!(text(&peer), ok("/a", true));
            assert!(peer.is_closed());
        })
        .expect("compio starts");
    }
}

#[test]
fn test_serve_connection_keeps_http_1_0_alive_when_asked() {
    Runtime::block_on_compio(|_| async move {
        let request = b"GET /a HTTP/1.0\r\nconnection: keep-alive\r\ncontent-length: 0\r\n\r\n";
        let peer = Peer::new(request, 8192);

        serve_connection(peer.clone(), echo).await.unwrap();

        let response = ok("/a", false).replace("\r\n\r\n", "\r\nconnection: keep-alive\r\n\r\n");
        assert_eq!(text(&peer), response);
        assert!(!peer.is_closed());
    })
    .expect("compio starts");
}

#[test]
fn test_serve_connection_refuses_a_bad_request() {
    let cases: [(&[u8], &str, &str); 4] = [
        (
            b"garbage\r\n\r\n",
            "400 Bad Request",
            "invalid HTTP message: ",
        ),
        (
            b"GET http://[::1 HTTP/1.1\r\n\r\n",
            "400 Bad Request",
            "invalid request target",
        ),
        (
            b"G\xc3\xa9T / HTTP/1.1\r\n\r\n",
            "400 Bad Request",
            "invalid HTTP message: ",
        ),
        (
            &[b'G'; MAX_HEAD_SIZE + 1],
            "431 Request Header Fields Too Large",
            "message head too large",
        ),
    ];
    for (request, status, error) in cases {
        Runtime::block_on_compio(|_| async move {
            let peer = Peer::new(request, 8192);

            let served = serve_connection(peer.clone(), echo).await.unwrap_err();

            assert!(served.to_string().contains(error), "{served}");
            let expected = format!(
                "HTTP/1.1 {status}\r\ncontent-type: text/plain; charset=utf-8\r\n\
                 content-length: 0\r\nconnection: close\r\n\r\n"
            );
            assert_eq!(text(&peer), expected);
            assert!(peer.is_closed());
        })
        .expect("compio starts");
    }
}

#[test]
fn test_serve_connection_fails_when_the_connection_ends_in_a_request() {
    Runtime::block_on_compio(|_| async move {
        let peer = Peer::new(b"GET /a HTTP/1.1\r\n", 8192);

        let served = serve_connection(peer.clone(), echo).await.unwrap_err();

        assert!(matches!(served, Error::ConnectionClosed), "{served}");
        assert!(peer.written().is_empty());
    })
    .expect("compio starts");
}

#[test]
fn test_serve_connection_returns_the_errors_of_the_connection() {
    for end in [End::Eof, End::Error] {
        Runtime::block_on_compio(|_| async move {
            let peer = Peer::new(b"GET /a HTTP/1.1\r\n\r\n", 8192);
            peer.end_with(end);
            peer.break_writes();

            let served = serve_connection(peer.clone(), echo).await.unwrap_err();

            assert!(matches!(served, Error::Io(_)), "{served}");
        })
        .expect("compio starts");
        Runtime::block_on_compio(|_| async move {
            let peer = Peer::new(b"garbage\r\n\r\n", 8192);
            peer.end_with(end);
            peer.break_writes();

            let served = serve_connection(peer.clone(), echo).await.unwrap_err();

            assert!(matches!(served, Error::Io(_)), "{served}");
        })
        .expect("compio starts");
    }
    Runtime::block_on_compio(|_| async move {
        let peer = Peer::new(b"GET /a HTTP/1.1\r\n", 8192);
        peer.end_with(End::Error);

        let served = serve_connection(peer.clone(), echo).await.unwrap_err();

        assert!(matches!(served, Error::Io(_)), "{served}");
    })
    .expect("compio starts");
}

/// Answers with the path, as the body.
fn echo(path: &str) -> Response {
    Response {
        status: StatusCode::OK,
        content_type: "text/plain",
        body: path.as_bytes().to_vec(),
    }
}

/// The response of [`echo`] to `path`.
fn ok(path: &str, close: bool) -> String {
    let connection = if close { "connection: close\r\n" } else { "" };
    format!(
        "HTTP/1.1 200 OK\r\ncontent-type: text/plain\r\ncontent-length: {}\r\n{connection}\r\n{path}",
        path.len()
    )
}

fn text(peer: &Peer) -> String {
    String::from_utf8(peer.written()).unwrap()
}
