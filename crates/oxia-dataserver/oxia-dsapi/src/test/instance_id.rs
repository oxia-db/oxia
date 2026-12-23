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

use http::HeaderValue;
use http::header::CONTENT_TYPE;

use super::*;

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
        let code = match check(SERVICE, METHOD, Some("instance-1"), &metadata) {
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
        check(service, method, None, &HeaderMap::new()).unwrap();
    }
}

#[test]
fn test_new_grpc_ins_id_verify_interceptors_unary_rejects_uninitialized_server() {
    let status = check(SERVICE, METHOD, None, &with_instance_ids(&["instance-1"])).unwrap_err();

    assert_eq!(
        format!("{status:?}"),
        format!("{:?}", Status::from(ProtocolError::NotInitialized))
    );
}

#[test]
fn test_check_messages() {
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
        let status = check(SERVICE, METHOD, Some("instance-1"), &with_instance_ids(ids));
        assert_eq!(status.unwrap_err().message(), message, "{ids:?}");
    }
}

/// As in Go, whose interceptors leave out the other methods of the health service
/// only: `List` needs the id.
#[test]
fn test_check_skips_health_watch() {
    let health = |method, bound| {
        let checked = check("grpc.health.v1.Health", method, bound, &HeaderMap::new());
        checked.map_err(|status| status.code())
    };
    assert_eq!(health("Watch", None), Ok(()));
    assert_eq!(health("List", None), Err(Code::Unavailable));
    assert_eq!(health("List", Some("a")), Err(Code::Unauthenticated));
}

#[test]
fn test_check_empty_bound_instance_id_binds_nothing() {
    // An empty id in the MANIFEST, which Go never writes, is no instance
    let status = check(SERVICE, METHOD, Some(""), &with_instance_ids(&[""])).unwrap_err();

    assert_eq!(
        format!("{status:?}"),
        format!("{:?}", Status::from(ProtocolError::NotInitialized))
    );
}

#[test]
fn test_check_quotes_the_unexpected_instance_id() {
    let mut metadata = HeaderMap::new();
    metadata.insert(
        METADATA_INSTANCE_ID,
        HeaderValue::from_bytes(b"\xffa\"b").unwrap(),
    );

    let status = check(SERVICE, METHOD, Some("a"), &metadata).unwrap_err();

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
