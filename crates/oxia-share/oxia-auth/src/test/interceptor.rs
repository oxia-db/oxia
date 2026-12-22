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
use std::io::Write;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};

use grpc_compio::Code;
use http::{HeaderMap, HeaderValue};
use oxia_rt::Runtime;

use super::*;
use crate::Authenticated;

#[test]
fn test_grpc_authentication_delegator_debug() {
    Runtime::block_on_compio(|runtime| async move {
        let delegator =
            GrpcAuthenticationDelegator::new(runtime, Rc::new(RecordingProvider::default()));
        assert_eq!(
            format!("{delegator:?}"),
            "GrpcAuthenticationDelegator { .. }"
        );
    })
    .expect("compio starts");
}

#[test]
fn test_grpc_authentication_delegator_call_rejects_a_call_without_peer() {
    Runtime::block_on_compio(|runtime| async move {
        let provider = Rc::new(RecordingProvider::default());
        let delegator = GrpcAuthenticationDelegator::new(runtime, provider.clone());
        let mut request = Request::new(());
        *request.metadata_mut() = bearer("token");

        let status = delegator.call(request).await.unwrap_err();

        assert_eq!(status.code(), Code::Unauthenticated);
        assert_eq!(status.message(), "unauthenticated: metadata fetch failed");
        assert_eq!(*provider.token.borrow(), "");
    })
    .expect("compio starts");
}

#[test]
fn test_validate_token_with_context() {
    Runtime::block_on_compio(|runtime| async move {
        let provider = RecordingProvider::default();
        let mut metadata = bearer_headers("token");
        metadata.insert("host", HeaderValue::from_static("localhost:6648"));
        let metadata = MetadataMap::from_headers(metadata);
        let validated = validate_token_with_context(&runtime, &metadata, Some(peer()), &provider);
        assert_eq!(validated.await.unwrap(), "user", "token");
        assert_eq!(*provider.token.borrow(), "token", "token");

        let mut metadata = HeaderMap::new();
        metadata.insert("host", HeaderValue::from_static("localhost:6648"));
        let metadata = MetadataMap::from_headers(metadata);
        let validated = validate_token_with_context(&runtime, &metadata, Some(peer()), &provider);
        let error = validated.await.unwrap_err();
        assert!(
            matches!(error, AuthError::Unauthenticated(_)),
            "missing header: {error}"
        );

        let metadata = MetadataMap::new();
        let validated = validate_token_with_context(&runtime, &metadata, Some(peer()), &provider);
        let error = validated.await.unwrap_err();
        assert!(
            matches!(error, AuthError::Unauthenticated(_)),
            "no metadata: {error}"
        );
    })
    .expect("compio starts");
}

#[test]
fn test_validate_token_with_context_rejects_missing_peer() {
    Runtime::block_on_compio(|runtime| async move {
        let provider = RecordingProvider::default();

        let metadata = bearer("token");
        let validated = validate_token_with_context(&runtime, &metadata, None, &provider);
        let error = validated.await.unwrap_err();

        assert!(matches!(error, AuthError::Unauthenticated(_)), "{error}");
        assert_eq!(*provider.token.borrow(), "");
    })
    .expect("compio starts");
}

/// A token sent without the prefix is taken whole, as Go's `TrimPrefix` does.
#[test]
fn test_validate_token_with_context_takes_a_token_without_prefix() {
    Runtime::block_on_compio(|runtime| async move {
        let provider = RecordingProvider::default();
        let mut metadata = HeaderMap::new();
        metadata.insert(
            METADATA_AUTHORIZATION_KEY,
            HeaderValue::from_static("token"),
        );
        let metadata = MetadataMap::from_headers(metadata);

        let validated = validate_token_with_context(&runtime, &metadata, Some(peer()), &provider);
        validated.await.unwrap();

        assert_eq!(*provider.token.borrow(), "token");
    })
    .expect("compio starts");
}

#[test]
fn test_validate_token_with_context_logs_the_peer_of_a_refused_call() {
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    Runtime::block_on_compio(|runtime| async move {
        // The subscriber of the thread that runs the body: a simulation runs
        // it on a thread of its own
        let logs = Logs::default();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_ansi(false)
            .with_writer({
                let logs = logs.clone();
                move || logs.clone()
            })
            .finish();
        let _logging = tracing::subscriber::set_default(subscriber);
        let token = bearer("secret-token-12345678");
        let validated =
            validate_token_with_context(&runtime, &token, Some(peer()), &RefusingProvider);
        let error = validated.await.unwrap_err();

        assert!(matches!(error, AuthError::Unauthenticated(_)), "{error}");
        assert_eq!(error.to_string(), "refused: unauthenticated");
        let no_token = MetadataMap::new();
        let validated =
            validate_token_with_context(&runtime, &no_token, Some(peer()), &RefusingProvider);
        let error = validated.await.unwrap_err();
        assert_eq!(error.to_string(), "unauthenticated: empty token");
        let logs = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        assert!(
            logs.contains("Receive empty token from the client"),
            "{logs}"
        );
        assert!(logs.contains("Failed to authenticate token"), "{logs}");
        assert!(logs.contains("127.0.0.1:1234"), "the peer: {logs}");
        assert!(logs.contains("[REDACTED]12345678"), "{logs}");
        assert!(!logs.contains("secret-token"), "{logs}");
    })
    .expect("compio starts");
}

#[test]
fn test_redact_token() {
    let cases = [
        ("empty", "", "[REDACTED]"),
        ("short", "abc", "[REDACTED]"),
        ("exactly8", "12345678", "[REDACTED]"),
        ("9chars", "123456789", "[REDACTED]23456789"),
        (
            "starts with redaction prefix",
            "[REDACTED]123456789",
            "[REDACTED]23456789",
        ),
        (
            "long token",
            "eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9.payload.signature",
            "[REDACTED]ignature",
        ),
    ];
    for (name, token, expected) in cases {
        let result = redact_token(token);
        assert_eq!(result, expected, "{name}");
        assert_ne!(
            result, token,
            "{name}: redacted output must differ from original token"
        );
    }
}

/// Accepts any token, and records the last one.
#[derive(Default)]
struct RecordingProvider {
    token: RefCell<String>,
}

impl AuthenticationProvider for RecordingProvider {
    fn authenticate<'a>(&'a self, _: &'a Runtime, token: &'a str) -> Authenticated<'a> {
        *self.token.borrow_mut() = token.to_owned();
        Box::pin(async { Ok("user".to_owned()) })
    }
}

fn bearer(token: &str) -> MetadataMap {
    MetadataMap::from_headers(bearer_headers(token))
}

fn bearer_headers(token: &str) -> HeaderMap {
    let mut metadata = HeaderMap::new();
    let value = HeaderValue::try_from(format!("{TOKEN_PREFIX}{token}")).unwrap();
    metadata.insert(METADATA_AUTHORIZATION_KEY, value);
    metadata
}

fn peer() -> SocketAddr {
    SocketAddr::from((Ipv4Addr::LOCALHOST, 1234))
}

struct RefusingProvider;

impl AuthenticationProvider for RefusingProvider {
    fn authenticate<'a>(&'a self, _: &'a Runtime, _: &'a str) -> Authenticated<'a> {
        Box::pin(async {
            Err(AuthError::Unauthenticated(
                "refused: unauthenticated".to_owned(),
            ))
        })
    }
}

#[derive(Clone, Default)]
struct Logs(Arc<Mutex<Vec<u8>>>);

impl Write for Logs {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
