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

const MAX_BODY: usize = 8;

#[test]
fn test_get_sends_a_request_that_closes_the_connection() {
    Runtime::block_on_compio(|_| async move {
        let peer = Peer::new(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok", 3);

        let body = get(peer.clone(), "h:1", "/a?b", "application/json", MAX_BODY).await;

        assert_eq!(body.unwrap(), b"ok");
        let request = String::from_utf8(peer.written()).unwrap();
        assert_eq!(
            request,
            "GET /a?b HTTP/1.1\r\nhost: h:1\r\nuser-agent: oxia\r\naccept: application/json\r\n\
             connection: close\r\n\r\n"
        );
        assert!(peer.is_closed());
    })
    .expect("compio starts");
}

#[test]
fn test_get_reads_the_body_as_the_response_delimits_it() {
    let cases: [(&[u8], &[u8]); 7] = [
        (
            b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nabcdef",
            b"abc",
        ),
        (
            b"HTTP/1.1 200 OK\r\ncontent-length: 3\r\ncontent-length: 3\r\n\r\nabc",
            b"abc",
        ),
        (b"HTTP/1.1 200 OK\r\n\r\nabcdefgh", b"abcdefgh"),
        (
            b"HTTP/1.0 200 OK\r\ntransfer-encoding: gzip\r\n\r\nabc",
            b"abc",
        ),
        (
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip, chunked\r\ncontent-length: 1\r\n\r\n\
              3;ext=1\r\nabc\r\n5\r\ndefgh\r\n0\r\ntrailer: t\r\n\r\n",
            b"abcdefgh",
        ),
        (
            b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\ncontent-length: 1\r\n\r\na",
            b"a",
        ),
        (b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n", b""),
    ];
    for (response, expected) in cases {
        for step in [1, 8192] {
            Runtime::block_on_compio(|_| async move {
                let peer = Peer::new(response, step);

                let body = get(peer, "h", "/", "*/*", MAX_BODY).await.unwrap();

                assert_eq!(body, expected, "{}", String::from_utf8_lossy(response));
            })
            .expect("compio starts");
        }
    }
}

#[test]
fn test_get_fails_on_a_response_that_it_does_not_take() {
    let cases: [(&[u8], &str); 18] = [
        (b"", "connection closed before message completed"),
        (
            b"HTTP/1.1 200 OK\r\n",
            "connection closed before message completed",
        ),
        (b"garbage\r\n\r\n", "invalid HTTP message: "),
        (b"HTTP/1.1 099 Low\r\n\r\n", "invalid status"),
        (
            b"HTTP/1.1 404 Not Found\r\n\r\n",
            "unexpected status 404 Not Found",
        ),
        (
            b"HTTP/1.1 200 OK\r\ncontent-length: 9\r\n\r\n",
            "length limit exceeded",
        ),
        (b"HTTP/1.1 200 OK\r\n\r\n123456789", "length limit exceeded"),
        (
            b"HTTP/1.1 200 OK\r\ncontent-length: 3\r\n\r\nab",
            "connection closed",
        ),
        (
            b"HTTP/1.1 200 OK\r\ncontent-length: x\r\n\r\n",
            "invalid content-length",
        ),
        (
            b"HTTP/1.1 200 OK\r\ncontent-length: 1\r\ncontent-length: 2\r\n\r\n",
            "conflicting content-length",
        ),
        (
            b"HTTP/1.1 200 OK\r\ncontent-length: \xff\r\n\r\n",
            "invalid header value",
        ),
        (
            b"HTTP/1.1 200 OK\r\ntransfer-encoding: \xff\r\n\r\n",
            "invalid header value",
        ),
        (
            b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n9\r\n",
            "length limit exceeded",
        ),
        (
            b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\nz\r\n",
            "invalid chunk size",
        ),
        (
            b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n1\r\nabc",
            "invalid chunk",
        ),
        (
            b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n1",
            "connection closed",
        ),
        (
            b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n2\r\na",
            "connection closed",
        ),
        (
            b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\nffffffffffffffff\r\n",
            "length limit exceeded",
        ),
    ];
    for (response, expected) in cases {
        Runtime::block_on_compio(|_| async move {
            let peer = Peer::new(response, 8192);

            let error = get(peer, "h", "/", "*/*", MAX_BODY).await.unwrap_err();

            let error = error.to_string();
            assert!(
                error.contains(expected),
                "{}: {error}",
                String::from_utf8_lossy(response)
            );
        })
        .expect("compio starts");
    }
}

#[test]
fn test_get_fails_on_a_head_too_large() {
    Runtime::block_on_compio(|_| async move {
        let mut response = b"HTTP/1.1 200 OK\r\nx: ".to_vec();
        response.resize(MAX_HEAD_SIZE + 2, b'x');
        let peer = Peer::new(&response, 8192);

        let error = get(peer, "h", "/", "*/*", MAX_BODY).await.unwrap_err();

        assert!(matches!(error, Error::HeadTooLarge), "{error}");
    })
    .expect("compio starts");
}

#[test]
fn test_get_returns_the_errors_of_the_connection() {
    Runtime::block_on_compio(|_| async move {
        let peer = Peer::new(b"", 8192);
        peer.break_writes();

        let error = get(peer, "h", "/", "*/*", MAX_BODY).await.unwrap_err();

        assert!(matches!(error, Error::Io(_)), "{error}");
    })
    .expect("compio starts");
    Runtime::block_on_compio(|_| async move {
        let peer = Peer::new(b"HTTP/1.1 200 OK\r\n\r\nab", 8192);
        peer.end_with(End::Error);

        let error = get(peer, "h", "/", "*/*", MAX_BODY).await.unwrap_err();

        assert!(matches!(error, Error::Io(_)), "{error}");
    })
    .expect("compio starts");
}
