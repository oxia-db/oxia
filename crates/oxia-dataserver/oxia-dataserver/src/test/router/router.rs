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

use buffa::Message;
use http::HeaderValue;
use oxia_config::DEFAULT_NAMESPACE;
use oxia_dsapi::headers::METADATA_TERM;
use oxia_proto::io::oxia::proto::v1::{
    CreateSessionRequest, ShardAssignments, ShardAssignmentsRequest, WriteRequest,
};
use oxia_proto::replication::{GetStatusRequest, NewTermRequest};
use oxia_rpc::grpc::METADATA_INSTANCE_ID;
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;

use super::*;
use crate::router::method::{Port, find};

/// The authority that the assignments of the tests allow.
const AUTHORITY: &str = "expected-host:6648";

/// The instance that the server of the tests is bound to.
const INSTANCE: &str = "cluster-a";

#[test]
fn test_validate_authority_rejects_wrong_authority() {
    let assignments = assignments_allowing(&[AUTHORITY]);

    let status = validate_authority(true, &assignments, Some("wrong-host:6648")).unwrap_err();

    assert_eq!(status.code(), Code::PermissionDenied);
    assert_eq!(
        status.message(),
        r#"oxia: unexpected authority "wrong-host:6648""#
    );
}

/// As Go's `HasAuthority`, the authority must be one of the allowed ones,
/// byte for byte: a short name, an IP, another port or another case of an
/// allowed one is refused, until the coordinator allows it, e.g. with
/// `allowExtraAuthorities`.
#[test]
fn test_validate_authority_matches_the_allowed_authorities_exactly() {
    let fqdn = "chaos-beta-0.chaos-beta-svc.oxia-chaos.svc.cluster.local:6648";
    let assignments = assignments_allowing(&[fqdn]);
    validate_authority(true, &assignments, Some(fqdn)).unwrap();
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
        let status = validate_authority(true, &assignments, Some(authority)).unwrap_err();
        assert_eq!(status.code(), Code::PermissionDenied, "{authority}");
        assert_eq!(
            status.message(),
            format!("oxia: unexpected authority {authority:?}")
        );
    }

    let assignments = assignments_allowing(&[fqdn, "chaos-beta-0:6648", "10.244.0.7:6648"]);
    for authority in ["chaos-beta-0:6648", "10.244.0.7:6648"] {
        validate_authority(true, &assignments, Some(authority)).unwrap();
    }
}

#[test]
fn test_validate_authority_returns_not_initialized_before_assignments_ready() {
    let assignments = ShardAssignmentsDispatcher::new();

    let status = validate_authority(true, &assignments, Some(AUTHORITY)).unwrap_err();

    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(
        format!("{status:?}"),
        format!("{:?}", Status::from(ProtocolError::NotInitialized))
    );
}

#[test]
fn test_validate_authority_skipped_when_disabled() {
    let assignments = ShardAssignmentsDispatcher::new();

    validate_authority(false, &assignments, Some("wrong-host:6648")).unwrap();
}

#[test]
fn test_validate_authority_rejects_missing_authority() {
    let assignments = assignments_allowing(&[]);

    let status = validate_authority(true, &assignments, None).unwrap_err();

    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(
        status.message(),
        "oxia: invalid authority: authority not identified"
    );
}

#[test]
fn test_validate_authority_rejects_invalid_authority() {
    let assignments = assignments_allowing(&["https://evil:6649"]);

    let status = validate_authority(true, &assignments, Some("https://evil:6649")).unwrap_err();

    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(
        status.message(),
        r#"oxia: invalid authority: authority address "https://evil:6649" must not contain a scheme"#
    );
}

#[test]
fn test_validate_authority_accepts_allowed_authority() {
    let assignments = assignments_allowing(&[AUTHORITY]);

    validate_authority(true, &assignments, Some(AUTHORITY)).unwrap();
}

/// The router refuses the authority before the shard is looked up.
#[test]
fn test_resolve_leader_validates_authority_before_leader_lookup() {
    let no_headers = HeaderMap::new();
    let route = route_public(
        public("Write"),
        &no_headers,
        Some(&write_request(Some(1))),
        Some("wrong-host:6648"),
        &assignments_allowing(&[AUTHORITY]),
        true,
    );

    assert_eq!(route.unwrap_err().code(), Code::PermissionDenied);
}

#[test]
fn test_get_shard_assignments_validates_authority() {
    let no_headers = HeaderMap::new();
    let route = route_public(
        public("GetShardAssignments"),
        &no_headers,
        Some(&ShardAssignmentsRequest::default().encode_to_vec()),
        Some("wrong-host:6648"),
        &assignments_allowing(&[AUTHORITY]),
        true,
    );

    assert_eq!(route.unwrap_err().code(), Code::PermissionDenied);
}

#[test]
fn test_get_shard_assignments_skips_authority_validation_when_disabled() {
    let no_headers = HeaderMap::new();
    let route = route_public(
        public("GetShardAssignments"),
        &no_headers,
        Some(&ShardAssignmentsRequest::default().encode_to_vec()),
        Some("wrong-host:6648"),
        &ShardAssignmentsDispatcher::new(),
        false,
    );

    assert_eq!(route.unwrap(), Route::NoShard);
}

#[test]
fn test_public_rpc_server_write_stream_invalid_metadata() {
    // A call has its headers: Go's case without metadata, which a call that
    // comes through grpc-go always has, is the one without any of them
    let cases = [
        ("no metadata", pairs(&[])),
        (
            "no shard",
            pairs(&[(METADATA_NAMESPACE, DEFAULT_NAMESPACE)]),
        ),
        ("no namespace", pairs(&[(METADATA_SHARD_ID, "0")])),
    ];
    for (name, metadata) in cases {
        let route = route_public(
            public("WriteStream"),
            &metadata,
            None,
            Some(AUTHORITY),
            &ShardAssignmentsDispatcher::new(),
            false,
        );
        assert!(route.is_err(), "{name}");
    }
}

#[test]
fn test_internal_replicate_invalid_metadata() {
    for (name, metadata, message) in invalid_replication_metadata() {
        let route = route_internal(internal("Replicate"), &metadata, None, Some(INSTANCE));
        let status = route.unwrap_err();
        assert!(status.message().contains(message), "{name}: {status:?}");
    }
}

#[test]
fn test_internal_send_snapshot_invalid_metadata() {
    for (name, metadata, message) in invalid_replication_metadata() {
        let route = route_internal(internal("SendSnapshot"), &metadata, None, Some(INSTANCE));
        let status = route.unwrap_err();
        assert!(status.message().contains(message), "{name}: {status:?}");
    }
}

#[test]
fn test_internal_get_info_accepts_matching_instance_id() {
    let metadata = pairs(&[(METADATA_INSTANCE_ID, INSTANCE)]);
    let route = route_internal(internal("GetInfo"), &metadata, Some(&[]), Some(INSTANCE));

    assert_eq!(route.unwrap(), Route::NoShard);
}

#[test]
fn test_internal_push_shard_assignments_accepts_matching_instance_id() {
    let metadata = pairs(&[(METADATA_INSTANCE_ID, INSTANCE)]);
    let route = route_internal(
        internal("PushShardAssignments"),
        &metadata,
        None,
        Some(INSTANCE),
    );

    assert_eq!(route.unwrap(), Route::NoShard);
}

#[test]
fn test_route_public_shard_field() {
    let no_headers = HeaderMap::new();
    let assignments = assignments_allowing(&[AUTHORITY]);
    let route = |method, message: &[u8]| {
        route_public(
            method,
            &no_headers,
            Some(message),
            Some(AUTHORITY),
            &assignments,
            true,
        )
    };

    assert_eq!(
        route(public("Write"), &write_request(Some(7))).unwrap(),
        shard_route(7)
    );
    // An optional shard of 0 is one
    assert_eq!(
        route(public("Write"), &write_request(Some(0))).unwrap(),
        shard_route(0)
    );
    // A shard that isn't optional is 0 when the request leaves it out
    let session = CreateSessionRequest::default().encode_to_vec();
    assert_eq!(
        route(public("CreateSession"), &session).unwrap(),
        shard_route(0)
    );

    let status = route(public("Write"), &write_request(None)).unwrap_err();
    assert_eq!(
        format!("{status:?}"),
        format!(
            "{:?}",
            Status::new(Code::InvalidArgument, "shard id is required")
        )
    );
}

/// As `resolveLeader`, the shard of a request is checked before its
/// authority, and as `WriteStream`, the headers are read before it.
#[test]
fn test_route_public_checks_the_authority_last() {
    let no_headers = HeaderMap::new();
    let assignments = assignments_allowing(&[AUTHORITY]);

    let status = route_public(
        public("Write"),
        &no_headers,
        Some(&write_request(None)),
        Some("wrong-host:6648"),
        &assignments,
        true,
    )
    .unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);

    let status = route_public(
        public("WriteStream"),
        &pairs(&[(METADATA_NAMESPACE, DEFAULT_NAMESPACE)]),
        None,
        Some("wrong-host:6648"),
        &assignments,
        true,
    )
    .unwrap_err();
    assert_eq!(
        format!("{status:?}"),
        format!(
            "{:?}",
            Status::new(
                Code::Unknown,
                "Request must include 'shard-id' metadata field"
            )
        )
    );
}

#[test]
fn test_route_public_write_stream() {
    let metadata = pairs(&[
        (METADATA_SHARD_ID, "3"),
        (METADATA_NAMESPACE, DEFAULT_NAMESPACE),
    ]);

    let route = route_public(
        public("WriteStream"),
        &metadata,
        None,
        Some(AUTHORITY),
        &assignments_allowing(&[AUTHORITY]),
        true,
    );

    assert_eq!(
        route.unwrap(),
        Route::Shard {
            shard: 3,
            namespace: Some(DEFAULT_NAMESPACE.as_bytes()),
            term: None,
        }
    );
}

/// Go decodes the request message before its checks: one that doesn't
/// decode gets `Internal` rather than a refusal of the router's.
#[test]
fn test_route_public_decodes_the_message_first() {
    let no_headers = HeaderMap::new();
    let assignments = assignments_allowing(&[AUTHORITY]);
    let route = |method, message: &[u8], authority| {
        route_public(
            method,
            &no_headers,
            Some(message),
            Some(authority),
            &assignments,
            true,
        )
    };
    // A put that isn't one, which the read of the shard skips
    let no_shard = b"\x12\x01\x00";
    let with_shard = b"\x08\x01\x12\x01\x00";

    let cases = [
        // The shard is required
        route(public("Write"), no_shard, AUTHORITY),
        // The authority is refused
        route(public("Write"), with_shard, "wrong-host:6648"),
        route(
            public("GetShardAssignments"),
            b"\x0a\x01",
            "wrong-host:6648",
        ),
        // The shard doesn't decode
        route(public("Write"), b"\x0a\x01a", AUTHORITY),
    ];
    for route in cases {
        assert_eq!(route.unwrap_err().code(), Code::Internal);
    }

    // A message that the router doesn't refuse is the shard's core's to
    // decode
    assert_eq!(
        route(public("Write"), with_shard, AUTHORITY).unwrap(),
        shard_route(1)
    );
}

#[test]
fn test_route_internal_shard_field() {
    let metadata = pairs(&[(METADATA_INSTANCE_ID, INSTANCE)]);
    let route =
        |method, message: &[u8]| route_internal(method, &metadata, Some(message), Some(INSTANCE));

    let new_term = NewTermRequest {
        shard: 5,
        ..Default::default()
    };
    assert_eq!(
        route(internal("NewTerm"), &new_term.encode_to_vec()).unwrap(),
        shard_route(5)
    );
    let status = GetStatusRequest::default().encode_to_vec();
    assert_eq!(
        route(internal("GetStatus"), &status).unwrap(),
        shard_route(0)
    );
}

/// The request message is decoded before the instance id is checked.
#[test]
fn test_route_internal_decodes_the_message_first() {
    let cases = [
        // The shard doesn't decode
        (&b"\x10\x80"[..], Some(INSTANCE)),
        (&b"\x10\x80"[..], None),
        // The shard does, but not the term, which is a varint
        (&b"\x10\x01\x1a\x00"[..], Some("cluster-b")),
    ];
    for (message, id) in cases {
        let metadata = id.map_or_else(HeaderMap::new, |id| pairs(&[(METADATA_INSTANCE_ID, id)]));
        let route = route_internal(
            internal("NewTerm"),
            &metadata,
            Some(message),
            Some(INSTANCE),
        );
        assert_eq!(route.unwrap_err().code(), Code::Internal, "{message:?}");
    }
}

#[test]
fn test_route_internal_replication_headers() {
    let cases = [
        (replication_metadata(&[(METADATA_TERM, "3")]), 3),
        // From a leader that predates the term
        (replication_metadata(&[]), -1),
    ];
    for (metadata, term) in &cases {
        let route = route_internal(internal("Replicate"), metadata, None, Some(INSTANCE));
        let expected = Route::Shard {
            shard: 1,
            namespace: Some(DEFAULT_NAMESPACE.as_bytes()),
            term: Some(*term),
        };
        assert_eq!(route.unwrap(), expected);
    }
}

/// The instance id first, then the shard, the namespace and the term, in
/// Go's order.
#[test]
fn test_route_internal_replication_order() {
    let cases = [
        (
            pairs(&[(METADATA_TERM, "x")]),
            Code::Unauthenticated,
            "oxia: instance id not identified",
        ),
        (
            pairs(&[(METADATA_INSTANCE_ID, INSTANCE), (METADATA_TERM, "x")]),
            Code::Unknown,
            "Request must include 'shard-id' metadata field",
        ),
        (
            pairs(&[
                (METADATA_INSTANCE_ID, INSTANCE),
                (METADATA_SHARD_ID, "1"),
                (METADATA_TERM, "x"),
            ]),
            Code::Unknown,
            "Request must include 'namespace' metadata field",
        ),
    ];
    for (metadata, code, message) in cases {
        let route = route_internal(internal("SendSnapshot"), &metadata, None, Some(INSTANCE));
        assert_eq!(
            format!("{:?}", route.unwrap_err()),
            format!("{:?}", Status::new(code, message))
        );
    }
}

#[test]
fn test_route_internal_handshake_skips_the_instance_id() {
    let no_headers = HeaderMap::new();
    let route = route_internal(internal("Handshake"), &no_headers, Some(&[]), None);

    assert_eq!(route.unwrap(), Route::NoShard);
}

/// The health service answers whatever authority a call names, and without the
/// id of the instance, but for `List` on the internal port: Go's check of the
/// id leaves out the two others only.
#[test]
fn test_route_health() {
    let no_headers = HeaderMap::new();
    let assignments = ShardAssignmentsDispatcher::new();
    for name in ["Check", "List", "Watch"] {
        let path = format!("/grpc.health.v1.Health/{name}");
        let [public, internal] = [Port::Public, Port::Internal].map(|port| find(port, &path));

        let route = route_public(
            public.unwrap(),
            &no_headers,
            Some(&[]),
            Some("10.0.0.1:6648"),
            &assignments,
            true,
        );
        assert_eq!(route.unwrap(), Route::NoShard, "{name}");

        let route = route_internal(internal.unwrap(), &no_headers, Some(&[]), None);
        let expected = match name {
            "List" => Err(Status::from(ProtocolError::NotInitialized)),
            _ => Ok(Route::NoShard),
        };
        assert_eq!(format!("{route:?}"), format!("{expected:?}"), "{name}");
    }
}

/// The checks of the calls that the router routes allocate nothing.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_route_allocations() {
    let assignments = assignments_allowing(&[AUTHORITY]);
    let write = write_request(Some(2));
    let stream = pairs(&[
        (METADATA_SHARD_ID, "2"),
        (METADATA_NAMESPACE, DEFAULT_NAMESPACE),
    ]);
    let replication = replication_metadata(&[(METADATA_TERM, "4")]);
    let no_headers = HeaderMap::new();
    let (write_method, stream_method, replicate) = (
        public("Write"),
        public("WriteStream"),
        internal("Replicate"),
    );

    let (n, routes) = allocated_bytes(|| {
        [
            route_public(
                write_method,
                &no_headers,
                Some(&write),
                Some(AUTHORITY),
                &assignments,
                true,
            ),
            route_public(
                stream_method,
                &stream,
                None,
                Some(AUTHORITY),
                &assignments,
                true,
            ),
            route_internal(replicate, &replication, None, Some(INSTANCE)),
        ]
    });

    assert!(routes.iter().all(Result::is_ok), "{routes:?}");
    assert_eq!(n, 0);
}

/// The read of the shard of a request agrees with buffa's decode of the
/// request: the same value when the decode takes the request, and an error
/// only when the decode fails.
#[test]
fn test_shard_field_as_the_decode() {
    let group = |depth| {
        let mut message = Vec::new();
        message.extend(std::iter::repeat_n(&b"\xa3\x01"[..], depth).flatten());
        message.extend(std::iter::repeat_n(&b"\xa4\x01"[..], depth).flatten());
        message
    };
    let cases = [
        ("empty", vec![], Ok(None)),
        ("shard", b"\x08\x05".to_vec(), Ok(Some(5))),
        ("the last value", b"\x08\x05\x08\x07".to_vec(), Ok(Some(7))),
        (
            "negative",
            b"\x08\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01".to_vec(),
            Ok(Some(-1)),
        ),
        (
            "after the other fields",
            b"\x78\x01\x79\x01\x02\x03\x04\x05\x06\x07\x08\x7a\x01\x00\x7d\x01\x02\x03\x04\x08\x09"
                .to_vec(),
            Ok(Some(9)),
        ),
        ("in a group", b"\xa3\x01\x08\x05\xa4\x01".to_vec(), Ok(None)),
        (
            "a put that isn't one",
            b"\x12\x01\x00\x08\x02".to_vec(),
            Ok(Some(2)),
        ),
        // A fixed64, whose bytes read as a varint and two fields
        (
            "not a varint",
            b"\x09\x05\x78\x01\x78\x01\x7a\x01\x00".to_vec(),
            Err(()),
        ),
        ("cut short", b"\x08\x80".to_vec(), Err(())),
        (
            "too long",
            b"\x08\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01".to_vec(),
            Err(()),
        ),
        ("a field cut short", b"\x7a\x05\x01".to_vec(), Err(())),
        ("an end of group", b"\x7c".to_vec(), Err(())),
        ("an invalid wire type", b"\x7e".to_vec(), Err(())),
        ("field 0", b"\x00".to_vec(), Err(())),
        (
            "a group closed by another",
            b"\xa3\x01\xac\x01".to_vec(),
            Err(()),
        ),
        ("a group not closed", b"\xa3\x01".to_vec(), Err(())),
        ("groups 100 deep", group(100), Ok(None)),
        ("groups 101 deep", group(101), Err(())),
    ];
    for (name, message, expected) in cases {
        let read = shard_field(&message, 1);
        assert_eq!(read.as_ref().copied().map_err(drop), expected, "{name}");
        let decoded = WriteRequest::decode_from_slice(&message).map(|request| request.shard);
        match (read, decoded) {
            (Ok(read), Ok(decoded)) => assert_eq!(read, decoded, "{name}"),
            // The decode reads more than the shard
            (Ok(_), Err(_)) => {}
            (Err(_), decoded) => assert!(decoded.is_err(), "{name}"),
        }
    }
}

/// The method `name` of the public port.
fn public(name: &str) -> &'static Method {
    find(
        Port::Public,
        &format!("/io.oxia.proto.v1.OxiaClient/{name}"),
    )
    .unwrap()
}

/// The method `name` of the internal port.
fn internal(name: &str) -> &'static Method {
    [
        "replication.OxiaCoordination",
        "replication.OxiaLogReplication",
    ]
    .into_iter()
    .find_map(|service| find(Port::Internal, &format!("/{service}/{name}")).ok())
    .unwrap()
}

/// The metadata with these values, in order.
fn pairs(values: &[(&'static str, &str)]) -> HeaderMap {
    let mut metadata = HeaderMap::new();
    for (key, value) in values {
        metadata.append(*key, HeaderValue::from_str(value).unwrap());
    }
    metadata
}

/// The metadata of a replication stream of shard 1 of the default namespace,
/// from the instance of the tests, with `extra` in addition.
fn replication_metadata(extra: &[(&'static str, &str)]) -> HeaderMap {
    let mut values = vec![
        (METADATA_INSTANCE_ID, INSTANCE),
        (METADATA_SHARD_ID, "1"),
        (METADATA_NAMESPACE, DEFAULT_NAMESPACE),
    ];
    values.extend_from_slice(extra);
    pairs(&values)
}

/// Go's invalid metadata of a replication stream, but for the split hash
/// ranges, which the shard's core reads, and what the message of the error
/// of each has, from the instance of the tests.
fn invalid_replication_metadata() -> [(&'static str, HeaderMap, &'static str); 4] {
    let from_instance = |values: &[(&'static str, &'static str)]| {
        let mut values = values.to_vec();
        values.push((METADATA_INSTANCE_ID, INSTANCE));
        pairs(&values)
    };
    [
        // A call has its headers: Go's case without metadata, which a call
        // that comes through grpc-go always has, is the one without any of
        // them
        ("no metadata", from_instance(&[]), METADATA_SHARD_ID),
        (
            "no shard",
            from_instance(&[(METADATA_NAMESPACE, DEFAULT_NAMESPACE)]),
            METADATA_SHARD_ID,
        ),
        (
            "no namespace",
            from_instance(&[(METADATA_SHARD_ID, "1")]),
            METADATA_NAMESPACE,
        ),
        (
            "invalid term",
            replication_metadata(&[(METADATA_TERM, "invalid")]),
            "invalid 'term' metadata field",
        ),
    ]
}

/// The assignments of a core, which allow `authorities`.
fn assignments_allowing(authorities: &[&str]) -> ShardAssignmentsDispatcher {
    let message = ShardAssignments {
        allowed_authorities: authorities.iter().map(|a| a.as_bytes().to_vec()).collect(),
        ..Default::default()
    };
    let assignments = ShardAssignmentsDispatcher::new();
    assignments.update(Arc::new(message.into()));
    assignments
}

fn write_request(shard: Option<i64>) -> Vec<u8> {
    WriteRequest {
        shard,
        ..Default::default()
    }
    .encode_to_vec()
}

fn shard_route(shard: i64) -> Route<'static> {
    Route::Shard {
        shard,
        namespace: None,
        term: None,
    }
}
