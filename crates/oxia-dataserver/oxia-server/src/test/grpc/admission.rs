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

use http::HeaderValue;
use http::header::CONTENT_TYPE;
use oxia_proto::io::oxia::proto::v1::ShardAssignments;

use super::*;

/// Checks a call to `method` of `service`, as [`check_instance_id`] its path.
fn check_method(
    service: &str,
    method: &str,
    bound: Option<&str>,
    metadata: &HeaderMap,
) -> Result<(), Status> {
    check_instance_id(&format!("/{service}/{method}"), bound, metadata)
}

/// The checks of the calls that go on allocate nothing.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_checks_allocate_nothing() {
    use oxia_rt::allocation::allocated_bytes;

    let assignments = assignments_allowing(&[AUTHORITY]);
    let mut headers = HeaderMap::new();
    headers.insert("instance-id", "cluster-a".parse().unwrap());
    let path = "/replication.OxiaLogReplication/Replicate";

    let (allocated, checked) = allocated_bytes(|| {
        check_authority(&assignments, Some(AUTHORITY))
            .and_then(|()| check_instance_id(path, Some("cluster-a"), &headers))
    });

    checked.unwrap();
    assert_eq!(allocated, 0);
}

/// The authority that the assignments of the tests allow.
const AUTHORITY: &str = "expected-host:6648";

#[test]
fn test_validate_authority_rejects_wrong_authority() {
    let assignments = assignments_allowing(&[AUTHORITY]);

    let refused = check_authority(&assignments, Some("wrong-host:6648"));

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
    check_authority(&assignments, Some(fqdn)).unwrap();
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
        let refused = check_authority(&assignments, Some(authority));
        let message = format!("oxia: unexpected authority {authority:?}");
        assert_refused(refused, Code::PermissionDenied, &message);
    }

    let assignments = assignments_allowing(&[fqdn, "chaos-beta-0:6648", "10.244.0.7:6648"]);
    for authority in ["chaos-beta-0:6648", "10.244.0.7:6648"] {
        check_authority(&assignments, Some(authority)).unwrap();
    }
}

#[test]
fn test_validate_authority_returns_not_initialized_before_assignments_ready() {
    let assignments = SlotAssignments::new();

    let status = check_authority(&assignments, Some(AUTHORITY)).unwrap_err();

    let expected = Status::from(ProtocolError::NotInitialized);
    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(format!("{status:?}"), format!("{expected:?}"));
}

#[test]
fn test_validate_authority_rejects_missing_authority() {
    let refused = check_authority(&assignments_allowing(&[]), None);

    let message = "oxia: invalid authority: authority not identified";
    assert_refused(refused, Code::InvalidArgument, message);
}

#[test]
fn test_validate_authority_rejects_invalid_authority() {
    let assignments = assignments_allowing(&["https://evil:6649"]);

    let refused = check_authority(&assignments, Some("https://evil:6649"));

    let message = r#"oxia: invalid authority: authority address "https://evil:6649" must not contain a scheme"#;
    assert_refused(refused, Code::InvalidArgument, message);
}

/// The method of Go's tests, which the check doesn't skip.
const SERVICE: &str = "io.oxia.proto.OxiaClient";
const METHOD: &str = "Read";

#[test]
fn test_new_grpc_ins_id_verify_interceptors_unary_checks_instance_id() {
    let mut no_id = HeaderMap::new();
    no_id.insert(CONTENT_TYPE, HeaderValue::from_static("application/grpc"));
    let cases = [
        ("matching id", with_instance_ids(&["instance-1"]), Code::Ok),
        (
            "unexpected id",
            with_instance_ids(&["instance-2"]),
            Code::PermissionDenied,
        ),
        ("no metadata", HeaderMap::new(), Code::Unauthenticated),
        ("no id", no_id, Code::Unauthenticated),
        ("empty id", with_instance_ids(&[""]), Code::InvalidArgument),
        (
            "repeated id",
            with_instance_ids(&["instance-1", "instance-1"]),
            Code::InvalidArgument,
        ),
    ];
    for (name, metadata, expected) in cases {
        let code = match check_method(SERVICE, METHOD, Some("instance-1"), &metadata) {
            Ok(()) => Code::Ok,
            Err(status) => status.code(),
        };
        assert_eq!(code, expected, "{name}");
    }
}

#[test]
fn test_new_grpc_ins_id_verify_interceptors_unary_skips_whitelisted_methods() {
    for (service, method) in [
        ("replication.OxiaCoordination", "Handshake"),
        ("grpc.health.v1.Health", "Check"),
    ] {
        check_method(service, method, None, &HeaderMap::new()).unwrap();
    }
}

#[test]
fn test_new_grpc_ins_id_verify_interceptors_unary_rejects_uninitialized_server() {
    let status =
        check_method(SERVICE, METHOD, None, &with_instance_ids(&["instance-1"])).unwrap_err();

    assert_eq!(
        format!("{status:?}"),
        format!("{:?}", Status::from(ProtocolError::NotInitialized))
    );
}

#[test]
fn test_check_instance_id_messages() {
    let cases: [(&[&str], &str); 5] = [
        (
            &["instance-2"],
            r#"oxia: unexpected instance id "instance-2""#,
        ),
        (&[], "oxia: instance id not identified"),
        (&[""], "oxia: instance id must not be empty"),
        (
            &["instance-1", "instance-1"],
            r#"oxia: instance id metadata "instance-id" must be provided only once"#,
        ),
        // Once is checked before empty
        (
            &["", ""],
            r#"oxia: instance id metadata "instance-id" must be provided only once"#,
        ),
    ];
    for (ids, message) in cases {
        let status = check_method(SERVICE, METHOD, Some("instance-1"), &with_instance_ids(ids));
        assert_eq!(status.unwrap_err().message(), message, "{ids:?}");
    }
}

/// As in Go, whose interceptors leave out the other methods of the health service
/// only: `List` needs the id.
#[test]
fn test_check_instance_id_skips_health_watch() {
    let health = |method, bound| {
        let checked = check_method("grpc.health.v1.Health", method, bound, &HeaderMap::new());
        checked.map_err(|status| status.code())
    };
    assert_eq!(health("Watch", None), Ok(()));
    assert_eq!(health("List", None), Err(Code::Unavailable));
    assert_eq!(health("List", Some("a")), Err(Code::Unauthenticated));
}

#[test]
fn test_check_instance_id_binds_nothing_to_an_empty_one() {
    // An empty id in the MANIFEST, which Go never writes, is no instance
    let status = check_method(SERVICE, METHOD, Some(""), &with_instance_ids(&[""])).unwrap_err();

    assert_eq!(
        format!("{status:?}"),
        format!("{:?}", Status::from(ProtocolError::NotInitialized))
    );
}

#[test]
fn test_check_instance_id_quotes_an_unexpected_one() {
    let mut metadata = HeaderMap::new();
    metadata.insert(
        METADATA_INSTANCE_ID,
        HeaderValue::from_bytes(b"\xffa\"b").unwrap(),
    );

    let status = check_method(SERVICE, METHOD, Some("a"), &metadata).unwrap_err();

    // Go's `%q` writes the byte that isn't UTF-8 as `\xff`
    assert_eq!(status.code(), Code::PermissionDenied);
    assert_eq!(
        status.message(),
        "oxia: unexpected instance id \"\u{fffd}a\\\"b\""
    );
}

/// The metadata of a call with `ids` in its `instance-id` header, in order.
fn with_instance_ids(ids: &[&str]) -> HeaderMap {
    let mut metadata = HeaderMap::new();
    for id in ids {
        metadata.append(METADATA_INSTANCE_ID, HeaderValue::from_str(id).unwrap());
    }
    metadata
}

#[track_caller]
fn assert_refused(refused: Result<(), Status>, code: Code, message: &str) {
    let status = refused.unwrap_err();
    assert_eq!((status.code(), status.message()), (code, message));
}

/// The assignments of a slot, which allow `authorities`.
fn assignments_allowing(authorities: &[&str]) -> SlotAssignments {
    let message = ShardAssignments {
        allowed_authorities: authorities.iter().map(|a| a.as_bytes().to_vec()).collect(),
        ..Default::default()
    };
    let assignments = SlotAssignments::new();
    assignments.update(Arc::new(message.into()));
    assignments
}
