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

use http::HeaderValue;
use oxia_runtime::Simulation;

use super::*;
use crate::rpc::auth::Authenticated;

#[test]
fn test_grpc_authentication_delegator_intercept_calls_handler_with_valid_token() {
    let provider = Rc::new(RecordingProvider::default());
    let sim = Simulation::new(1);
    let delegator = GrpcAuthenticationDelegator::new(sim.runtime(), provider.clone());

    let checked = sim.block_on(delegator.intercept(&bearer("token"), Some(peer())));

    checked.unwrap();
    assert_eq!(*provider.token.borrow(), "token");
}

#[test]
fn test_grpc_authentication_delegator_debug() {
    let sim = Simulation::new(1);
    let delegator =
        GrpcAuthenticationDelegator::new(sim.runtime(), Rc::new(RecordingProvider::default()));
    assert_eq!(
        format!("{delegator:?}"),
        "GrpcAuthenticationDelegator { .. }"
    );
}

#[test]
fn test_grpc_authentication_delegator_intercept_rejects_missing_token() {
    let provider = Rc::new(RecordingProvider::default());
    let sim = Simulation::new(1);
    let delegator = GrpcAuthenticationDelegator::new(sim.runtime(), provider.clone());

    let status = sim
        .block_on(delegator.intercept(&HeaderMap::new(), Some(peer())))
        .unwrap_err();

    assert_eq!(status.code(), Code::Unauthenticated);
    assert!(status.message().contains("unauthenticated"), "{status:?}");
    assert_eq!(*provider.token.borrow(), "");
}

#[test]
fn test_validate_token_with_context() {
    let sim = Simulation::new(1);
    let runtime = sim.runtime();

    let provider = RecordingProvider::default();
    let mut metadata = bearer("token");
    metadata.insert("host", HeaderValue::from_static("localhost:6648"));
    let validated = validate_token_with_context(&runtime, &metadata, Some(peer()), &provider);
    assert_eq!(sim.block_on(validated).unwrap(), "user", "token");
    assert_eq!(*provider.token.borrow(), "token", "token");

    let mut metadata = HeaderMap::new();
    metadata.insert("host", HeaderValue::from_static("localhost:6648"));
    let validated = validate_token_with_context(&runtime, &metadata, Some(peer()), &provider);
    let error = sim.block_on(validated).unwrap_err();
    assert!(error.is_unauthenticated(), "missing header: {error}");

    let metadata = HeaderMap::new();
    let validated = validate_token_with_context(&runtime, &metadata, Some(peer()), &provider);
    let error = sim.block_on(validated).unwrap_err();
    assert!(error.is_unauthenticated(), "no metadata: {error}");
}

#[test]
fn test_validate_token_with_context_rejects_missing_peer() {
    let sim = Simulation::new(1);
    let provider = RecordingProvider::default();

    let (runtime, metadata) = (sim.runtime(), bearer("token"));
    let validated = validate_token_with_context(&runtime, &metadata, None, &provider);
    let error = sim.block_on(validated).unwrap_err();

    assert!(error.is_unauthenticated(), "{error}");
    assert_eq!(*provider.token.borrow(), "");
}

/// A token sent without the prefix is taken whole, as Go's `TrimPrefix` does.
#[test]
fn test_validate_token_with_context_takes_a_token_without_prefix() {
    let sim = Simulation::new(1);
    let provider = RecordingProvider::default();
    let mut metadata = HeaderMap::new();
    metadata.insert(
        METADATA_AUTHORIZATION_KEY,
        HeaderValue::from_static("token"),
    );

    let runtime = sim.runtime();
    let validated = validate_token_with_context(&runtime, &metadata, Some(peer()), &provider);
    sim.block_on(validated).unwrap();

    assert_eq!(*provider.token.borrow(), "token");
}

#[test]
fn test_grpc_authentication_delegator_intercept_rejects_refused_token() {
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let sim = Simulation::new(1);
    let delegator = GrpcAuthenticationDelegator::new(sim.runtime(), Rc::new(RefusingProvider));

    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_ansi(false)
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .finish();
    let status = tracing::subscriber::with_default(subscriber, || {
        sim.block_on(delegator.intercept(&bearer("secret-token-12345678"), Some(peer())))
    })
    .unwrap_err();

    assert_eq!(status.code(), Code::Unauthenticated);
    assert_eq!(status.message(), "refused: unauthenticated");
    let logs = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
    assert!(logs.contains("Failed to authenticate token"), "{logs}");
    assert!(logs.contains("[REDACTED]12345678"), "{logs}");
    assert!(!logs.contains("secret-token"), "{logs}");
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

fn bearer(token: &str) -> HeaderMap {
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
