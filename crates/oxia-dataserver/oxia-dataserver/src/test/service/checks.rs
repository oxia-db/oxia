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

use std::sync::Arc;

#[cfg(not(target_env = "msvc"))]
use http::HeaderMap;
use oxia_error::Code;
use oxia_proto::io::oxia::proto::v1::ShardAssignments;
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;

use super::*;

/// The authority that the assignments of the tests allow.
const AUTHORITY: &str = "expected-host:6648";

#[track_caller]
fn assert_refused(refused: Result<(), Status>, code: Code, message: &str) {
    let status = refused.unwrap_err();
    assert_eq!((status.code(), status.message()), (code, message));
}

#[test]
fn test_validate_authority_rejects_wrong_authority() {
    let assignments = assignments_allowing(&[AUTHORITY]);

    let refused = validate_authority(&assignments, Some("wrong-host:6648"));

    let message = r#"oxia: unexpected authority "wrong-host:6648""#;
    assert_refused(refused, Code::PermissionDenied, message);
}

/// As Go's `HasAuthority`, the authority must be one of the allowed ones,
/// byte for byte: a short name, an IP, another port or another case of an
/// allowed one is refused, until the coordinator allows it, e.g. with
/// `allowExtraAuthorities`.
#[test]
fn test_validate_authority_matches_the_allowed_authorities_exactly() {
    let fqdn = "chaos-beta-0.chaos-beta-svc.oxia-chaos.svc.cluster.local:6648";
    let assignments = assignments_allowing(&[fqdn]);
    validate_authority(&assignments, Some(fqdn)).unwrap();
    let others = [
        "chaos-beta-0:6648",
        "chaos-beta-0.chaos-beta-svc:6648",
        "10.244.0.7:6648",
        "[fd00::7]:6648",
        "chaos-beta-0.chaos-beta-svc.oxia-chaos.svc.cluster.local:443",
        "Chaos-Beta-0.chaos-beta-svc.oxia-chaos.svc.cluster.local:6648",
        "chaos-beta-0.chaos-beta-svc.oxia-chaos.svc.cluster.local.:6648",
    ];
    for authority in others {
        let refused = validate_authority(&assignments, Some(authority));
        let message = format!("oxia: unexpected authority {authority:?}");
        assert_refused(refused, Code::PermissionDenied, &message);
    }

    let assignments = assignments_allowing(&[fqdn, "chaos-beta-0:6648", "10.244.0.7:6648"]);
    for authority in ["chaos-beta-0:6648", "10.244.0.7:6648"] {
        validate_authority(&assignments, Some(authority)).unwrap();
    }
}

#[test]
fn test_validate_authority_returns_not_initialized_before_assignments_ready() {
    let assignments = ShardAssignmentsDispatcher::new();

    let status = validate_authority(&assignments, Some(AUTHORITY)).unwrap_err();

    let expected = Status::from(ProtocolError::NotInitialized);
    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(format!("{status:?}"), format!("{expected:?}"));
}

#[test]
fn test_validate_authority_rejects_missing_authority() {
    let refused = validate_authority(&assignments_allowing(&[]), None);

    let message = "oxia: invalid authority: authority not identified";
    assert_refused(refused, Code::InvalidArgument, message);
}

#[test]
fn test_validate_authority_rejects_invalid_authority() {
    let assignments = assignments_allowing(&["https://evil:6649"]);

    let refused = validate_authority(&assignments, Some("https://evil:6649"));

    let message = r#"oxia: invalid authority: authority address "https://evil:6649" must not contain a scheme"#;
    assert_refused(refused, Code::InvalidArgument, message);
}

/// The checks of the calls that go on allocate nothing.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_checks_allocate_nothing() {
    let assignments = assignments_allowing(&[AUTHORITY]);
    let mut headers = HeaderMap::new();
    headers.insert("instance-id", "cluster-a".parse().unwrap());
    let path = "/replication.OxiaLogReplication/Replicate";
    let (service, method) = split_path(path);

    let (allocated, checked) = allocated_bytes(|| {
        validate_authority(&assignments, Some(AUTHORITY))
            .and_then(|()| instance_id::check(service, method, Some("cluster-a"), &headers))
    });

    checked.unwrap();
    assert_eq!(allocated, 0);
}

/// The assignments of a slot, which allow `authorities`.
fn assignments_allowing(authorities: &[&str]) -> ShardAssignmentsDispatcher {
    let message = ShardAssignments {
        allowed_authorities: authorities.iter().map(|a| a.as_bytes().to_vec()).collect(),
        ..Default::default()
    };
    let assignments = ShardAssignmentsDispatcher::new();
    assignments.update(Arc::new(message.into()));
    assignments
}
