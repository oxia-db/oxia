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

#![cfg_attr(target_env = "msvc", allow(dead_code, unused_imports))]

use std::hint::black_box;

use http::{Request, Uri};
#[cfg(not(target_env = "msvc"))]
use oxia_runtime::allocation::allocated_bytes;

use super::*;

/// What grpc-go 1.85's server did with a request.
#[derive(Debug, Clone, Copy)]
enum Go {
    /// It ran the call, and its answer had this content type.
    Ran(&'static str),
    /// It answered at once, with this HTTP status, code and content type.
    Answered(u16, Code, &'static str),
}

use Go::{Answered, Ran};

/// The fields of the base head that a row drops.
type Fields = &'static [&'static str];

/// The fields, and their values, that a row adds to the base head.
type Additions = &'static [(&'static str, &'static [u8])];

const GRPC: &str = "application/grpc";
const PROTO: &str = "application/grpc+proto";

/// The head of a call of a client of gRPC's, which the rows change.
const BASE: &[(&str, &[u8])] = &[
    (":method", b"POST"),
    (":scheme", b"http"),
    (":path", b"/test.Echo/Stream"),
    (":authority", b"a:1"),
    ("content-type", b"application/grpc"),
    ("te", b"trailers"),
];

/// Heads of requests, as the fields of the base head that each drops and the
/// fields that it adds, and what grpc-go 1.85's server did with each, sent in
/// raw HTTP/2 frames. The server's tests have the rows whose path matters,
/// and those that h2 resets itself.
#[rustfmt::skip]
const GO_HEADS: &[(&str, Fields, Additions, Go)] = &[
    ("ok", &[], &[], Ran(GRPC)),
    ("content-type missing", &["content-type"], &[], Answered(415, Code::InvalidArgument, GRPC)),
    ("content-type application/json", &["content-type"], &[("content-type", b"application/json")], Answered(415, Code::InvalidArgument, GRPC)),
    ("content-type application/grpc+proto", &["content-type"], &[("content-type", b"application/grpc+proto")], Ran("application/grpc+proto")),
    ("content-type application/grpc+json", &["content-type"], &[("content-type", b"application/grpc+json")], Ran("application/grpc+json")),
    ("content-type application/grpc;charset=utf-8", &["content-type"], &[("content-type", b"application/grpc;charset=utf-8")], Ran("application/grpc+charset=utf-8")),
    ("content-type application/grpc+", &["content-type"], &[("content-type", b"application/grpc+")], Ran(GRPC)),
    ("content-type application/grpcx", &["content-type"], &[("content-type", b"application/grpcx")], Answered(415, Code::InvalidArgument, GRPC)),
    ("content-type Application/grpc", &["content-type"], &[("content-type", b"Application/grpc")], Answered(415, Code::InvalidArgument, GRPC)),
    ("content-type invalid then valid", &["content-type"], &[("content-type", b"text/plain"), ("content-type", b"application/grpc+a")], Ran("application/grpc+a")),
    ("content-type valid then invalid", &["content-type"], &[("content-type", b"application/grpc+a"), ("content-type", b"text/plain")], Ran("application/grpc+a")),
    ("content-type two valid", &["content-type"], &[("content-type", b"application/grpc+a"), ("content-type", b"application/grpc+b")], Ran("application/grpc+b")),
    ("grpc-timeout 1x", &[], &[("grpc-timeout", b"1x")], Answered(400, Code::Internal, GRPC)),
    ("grpc-timeout empty", &[], &[("grpc-timeout", b"")], Answered(400, Code::Internal, GRPC)),
    ("grpc-timeout 0S", &[], &[("grpc-timeout", b"0S")], Answered(200, Code::DeadlineExceeded, GRPC)),
    ("grpc-timeout 0n", &[], &[("grpc-timeout", b"0n")], Answered(200, Code::DeadlineExceeded, GRPC)),
    ("grpc-timeout 1S", &[], &[("grpc-timeout", b"1S")], Ran(GRPC)),
    ("grpc-timeout 1S then 1x", &[], &[("grpc-timeout", b"1S"), ("grpc-timeout", b"1x")], Answered(400, Code::Internal, GRPC)),
    ("grpc-timeout 1x then 1S", &[], &[("grpc-timeout", b"1x"), ("grpc-timeout", b"1S")], Answered(400, Code::Internal, GRPC)),
    ("grpc-timeout 0S then 1S", &[], &[("grpc-timeout", b"0S"), ("grpc-timeout", b"1S")], Ran(GRPC)),
    ("grpc-timeout 1S then 0S", &[], &[("grpc-timeout", b"1S"), ("grpc-timeout", b"0S")], Answered(200, Code::DeadlineExceeded, GRPC)),
    ("method GET", &[":method"], &[(":method", b"GET")], Answered(405, Code::Internal, GRPC)),
    ("method PUT", &[":method"], &[(":method", b"PUT")], Answered(405, Code::Internal, GRPC)),
    ("method post", &[":method"], &[(":method", b"post")], Answered(405, Code::Internal, GRPC)),
    ("no authority, host", &[":authority"], &[("host", b"h:1")], Ran(GRPC)),
    ("no authority, no host", &[":authority"], &[], Answered(400, Code::Internal, GRPC)),
    ("authority and host", &[], &[("host", b"h:1")], Ran(GRPC)),
    ("no authority, two hosts", &[":authority"], &[("host", b"h:1"), ("host", b"h:2")], Answered(400, Code::Internal, GRPC)),
    ("authority, two hosts", &[], &[("host", b"h:1"), ("host", b"h:2")], Answered(400, Code::Internal, GRPC)),
    ("grpc-encoding gzip", &[], &[("grpc-encoding", b"gzip")], Answered(200, Code::Unimplemented, GRPC)),
    ("grpc-encoding identity", &[], &[("grpc-encoding", b"identity")], Ran(GRPC)),
    ("grpc-encoding empty", &[], &[("grpc-encoding", b"")], Ran(GRPC)),
    ("grpc-encoding gzip then identity", &[], &[("grpc-encoding", b"gzip"), ("grpc-encoding", b"identity")], Ran(GRPC)),
    ("grpc-encoding identity then gzip", &[], &[("grpc-encoding", b"identity"), ("grpc-encoding", b"gzip")], Answered(200, Code::Unimplemented, GRPC)),
    ("grpc-encoding Identity", &[], &[("grpc-encoding", b"Identity")], Answered(200, Code::Unimplemented, GRPC)),
    ("te missing", &["te"], &[], Ran(GRPC)),
    ("user-agent", &[], &[("user-agent", b"x")], Ran(GRPC)),
    ("GET + grpc-timeout 0S", &[":method"], &[(":method", b"GET"), ("grpc-timeout", b"0S")], Answered(405, Code::Internal, GRPC)),
    ("grpc-timeout 0S + unknown method", &[":path"], &[(":path", b"/test.Echo/Unknown"), ("grpc-timeout", b"0S")], Answered(200, Code::DeadlineExceeded, GRPC)),
    ("grpc-timeout 0S + path no slash", &[":path"], &[(":path", b"/x"), ("grpc-timeout", b"0S")], Answered(200, Code::DeadlineExceeded, GRPC)),
    ("grpc-timeout 0S + grpc-encoding gzip", &[], &[("grpc-timeout", b"0S"), ("grpc-encoding", b"gzip")], Answered(200, Code::DeadlineExceeded, GRPC)),
    ("unknown method + grpc-encoding gzip", &[":path"], &[(":path", b"/test.Echo/Unknown"), ("grpc-encoding", b"gzip")], Answered(200, Code::Unimplemented, GRPC)),
    ("content-type bad + grpc-timeout 1x", &["content-type"], &[("content-type", b"text/plain"), ("grpc-timeout", b"1x")], Answered(415, Code::InvalidArgument, GRPC)),
    ("content-type bad + no authority", &["content-type", ":authority"], &[("content-type", b"text/plain")], Answered(415, Code::InvalidArgument, GRPC)),
    ("content-type bad + GET", &["content-type", ":method"], &[("content-type", b"text/plain"), (":method", b"GET")], Answered(415, Code::InvalidArgument, GRPC)),
    ("content-type bad + grpc-timeout 0S", &["content-type"], &[("content-type", b"text/plain"), ("grpc-timeout", b"0S")], Answered(415, Code::InvalidArgument, GRPC)),
    ("two hosts + content-type bad", &["content-type"], &[("content-type", b"text/plain"), ("host", b"h:1"), ("host", b"h:2")], Answered(400, Code::Internal, GRPC)),
    ("grpc-timeout 1x + GET", &[":method"], &[(":method", b"GET"), ("grpc-timeout", b"1x")], Answered(400, Code::Internal, GRPC)),
    ("grpc-timeout 1x + no authority", &[":authority"], &[("grpc-timeout", b"1x")], Answered(400, Code::Internal, GRPC)),
    ("no authority + GET", &[":authority", ":method"], &[(":method", b"GET")], Answered(400, Code::Internal, GRPC)),
    ("x-bin bad + GET", &[":method"], &[(":method", b"GET"), ("x-bin", b"!")], Answered(400, Code::Internal, GRPC)),
    ("x-bin bad + grpc-timeout 0S", &[], &[("x-bin", b"!"), ("grpc-timeout", b"0S")], Answered(400, Code::Internal, GRPC)),
    ("no authority + grpc-timeout 0S", &[":authority"], &[("grpc-timeout", b"0S")], Answered(400, Code::Internal, GRPC)),
    ("GET + unknown method", &[":path", ":method"], &[(":path", b"/test.Echo/Unknown"), (":method", b"GET")], Answered(405, Code::Internal, GRPC)),
    ("GET + grpc-encoding gzip", &[":method"], &[(":method", b"GET"), ("grpc-encoding", b"gzip")], Answered(405, Code::Internal, GRPC)),
    ("x-bin \"\"", &[], &[("x-bin", b"")], Ran(GRPC)),
    ("x-bin \"A\"", &[], &[("x-bin", b"A")], Answered(400, Code::Internal, GRPC)),
    ("x-bin \"Zg\"", &[], &[("x-bin", b"Zg")], Ran(GRPC)),
    ("x-bin \"Zg=\"", &[], &[("x-bin", b"Zg=")], Answered(400, Code::Internal, GRPC)),
    ("x-bin \"Zm9v\"", &[], &[("x-bin", b"Zm9v")], Ran(GRPC)),
    ("x-bin \"-_-_\"", &[], &[("x-bin", b"-_-_")], Answered(400, Code::Internal, GRPC)),
    ("x-bin \"\\xff\\xff\\xff\\xff\"", &[], &[("x-bin", b"\xff\xff\xff\xff")], Answered(400, Code::Internal, GRPC)),
    ("grpc-trace-bin bad", &[], &[("grpc-trace-bin", b"!")], Answered(400, Code::Internal, GRPC)),
    ("grpc-status-details-bin bad", &[], &[("grpc-status-details-bin", b"!")], Answered(400, Code::Internal, GRPC)),
    ("x-bin-suffix not bin (x-binx)", &[], &[("x-binx", b"!")], Ran(GRPC)),
    ("content-type bad + x-bin bad", &["content-type"], &[("content-type", b"text/plain"), ("x-bin", b"!")], Answered(415, Code::InvalidArgument, GRPC)),
    ("+proto + two hosts", &["content-type"], &[("content-type", b"application/grpc+proto"), ("host", b"h:1"), ("host", b"h:2")], Answered(400, Code::Internal, PROTO)),
    ("+proto + grpc-timeout 1x", &["content-type"], &[("content-type", b"application/grpc+proto"), ("grpc-timeout", b"1x")], Answered(400, Code::Internal, PROTO)),
    ("+proto + x-bin bad", &["content-type"], &[("content-type", b"application/grpc+proto"), ("x-bin", b"!")], Answered(400, Code::Internal, PROTO)),
    ("+proto + no authority", &["content-type", ":authority"], &[("content-type", b"application/grpc+proto")], Answered(400, Code::Internal, PROTO)),
    ("+proto + GET", &["content-type", ":method"], &[("content-type", b"application/grpc+proto"), (":method", b"GET")], Answered(405, Code::Internal, PROTO)),
    ("+proto + grpc-timeout 0S", &["content-type"], &[("content-type", b"application/grpc+proto"), ("grpc-timeout", b"0S")], Answered(200, Code::DeadlineExceeded, PROTO)),
    ("+proto + grpc-encoding gzip", &["content-type"], &[("content-type", b"application/grpc+proto"), ("grpc-encoding", b"gzip")], Answered(200, Code::Unimplemented, PROTO)),
];

#[test]
fn test_check() {
    for &(name, drop, add, go) in GO_HEADS {
        let checked = check(&head(drop, add));
        match go {
            Ran(content_type) => {
                let start = checked.unwrap_or_else(|refusal| panic!("{name}: {refusal:?}"));
                assert_eq!(start.content_type, content_type, "{name}");
            }
            Answered(http_status, code, content_type) => {
                let refusal = checked.expect_err(name);
                assert_eq!(refusal.http_status.as_u16(), http_status, "{name}");
                assert_eq!(refusal.status.code(), code, "{name}");
                assert_eq!(refusal.content_type, content_type, "{name}");
            }
        }
    }
}

/// grpc-go refuses a call with any malformed `grpc-timeout`, and takes the
/// last one.
#[test]
fn test_check_takes_the_last_timeout() {
    let timeout = |add: &[(&str, &[u8])]| check(&head(&[], add)).unwrap().timeout;
    assert_eq!(timeout(&[]), None);
    assert_eq!(
        timeout(&[("grpc-timeout", b"100m")]),
        Some(Duration::from_millis(100))
    );
    assert_eq!(
        timeout(&[("grpc-timeout", b"0S"), ("grpc-timeout", b"2S")]),
        Some(Duration::from_secs(2))
    );
}

/// The texts are the Rust server's own (D46), and say what is wrong.
#[test]
fn test_check_messages() {
    let message = |drop: &[&str], add: &[(&str, &[u8])]| {
        check(&head(drop, add))
            .unwrap_err()
            .status
            .message()
            .to_owned()
    };
    assert_eq!(
        message(&[], &[("host", b"h:1"), ("host", b"h:2")]),
        "2 host headers, where one at most is allowed"
    );
    assert_eq!(message(&["content-type"], &[]), "no content-type");
    assert_eq!(
        message(&["content-type"], &[("content-type", b"text/plain")]),
        "content-type \"text/plain\" is not gRPC's"
    );
    assert_eq!(
        message(&[], &[("grpc-timeout", b"1x")]),
        "malformed grpc-timeout \"1x\""
    );
    assert_eq!(
        message(&[], &[("x-bin", b"!")]),
        "malformed base64 in header x-bin"
    );
    assert_eq!(
        message(&[":authority"], &[]),
        "no :authority and no host header"
    );
    assert_eq!(
        message(&[":method"], &[(":method", b"GET")]),
        "method GET where gRPC takes POST"
    );
    assert_eq!(
        message(&[], &[("grpc-timeout", b"0S")]),
        "deadline exceeded before the call started"
    );
    assert_eq!(
        message(&[], &[("grpc-encoding", b"gzip")]),
        "no decompressor for grpc-encoding \"gzip\""
    );
}

/// A call of a client of gRPC's starts with no allocation.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_check_allocations() {
    let head = head(&[], &[("grpc-timeout", b"10S"), ("x-bin", b"Zm9v")]);
    let (n, checked) = allocated_bytes(|| check(black_box(&head)));
    assert_eq!(n, 0);
    assert_eq!(
        checked,
        Ok(Start {
            content_type: HeaderValue::from_static(GRPC),
            timeout: Some(Duration::from_secs(10)),
        })
    );
}

/// The base head with the fields named in `drop` removed, and those of `add`
/// added, as h2 hands it over: the pseudo-headers in the method and the URI,
/// whose scheme h2 keeps only with an authority.
fn head(drop: &[&str], add: &[(&str, &[u8])]) -> request::Parts {
    let (mut head, ()) = Request::new(()).into_parts();
    let (mut scheme, mut authority, mut path) = (None, None, None);
    let fields = BASE.iter().filter(|(name, _)| !drop.contains(name));
    for &(name, value) in fields.chain(add) {
        match name {
            ":method" => head.method = Method::from_bytes(value).unwrap(),
            ":scheme" => scheme = Some(value),
            ":authority" => authority = Some(value),
            ":path" => path = Some(value),
            _ => {
                let name = HeaderName::from_bytes(name.as_bytes()).unwrap();
                head.headers
                    .append(name, HeaderValue::from_bytes(value).unwrap());
            }
        }
    }
    let mut uri = Uri::builder();
    if let Some(authority) = authority {
        uri = uri.scheme(scheme.unwrap()).authority(authority);
    }
    head.uri = uri.path_and_query(path.unwrap()).build().unwrap();
    head
}
