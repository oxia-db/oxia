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

use http::{HeaderMap, HeaderValue};

use super::*;
use crate::tests::local::admit;

/// The server of a call, which is bound to an instance, or to none.
struct Bound(Option<&'static str>);

impl ServerInstance for Bound {
    fn instance_id(&self) -> Option<&str> {
        self.0
    }

    fn is_closing(&self) -> bool {
        false
    }
}

/// What the layer makes of a call to `path`, on a server that is `bound`.
async fn check(path: &str, bound: Option<&'static str>, metadata: &HeaderMap) -> (Status, u64) {
    let mut fields = vec![(":authority", &b"localhost:6649"[..])];
    fields.extend(
        metadata
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_bytes())),
    );
    admit(InstanceControl(Bound(bound)), path, &fields).await
}

/// Checks a call to `method` of `service`.
async fn check_method(
    service: &str,
    method: &str,
    bound: Option<&'static str>,
    metadata: &HeaderMap,
) -> Result<(), Status> {
    match check(&format!("/{service}/{method}"), bound, metadata).await {
        (status, _) if status.code() == Code::Ok => Ok(()),
        (status, _) => Err(status),
    }
}

/// The method of Go's tests, which the check doesn't skip.
const SERVICE: &str = "io.oxia.proto.OxiaClient";
const METHOD: &str = "Read";

#[compio::test]
async fn test_new_grpc_ins_id_verify_interceptors_unary_checks_instance_id() {
    let mut no_id = HeaderMap::new();
    no_id.insert("x-other", HeaderValue::from_static("instance-1"));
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
        let code = match check_method(SERVICE, METHOD, Some("instance-1"), &metadata).await {
            Ok(()) => Code::Ok,
            Err(status) => status.code(),
        };
        assert_eq!(code, expected, "{name}");
    }
}

#[compio::test]
async fn test_new_grpc_ins_id_verify_interceptors_unary_skips_whitelisted_methods() {
    for (service, method) in [
        ("replication.OxiaCoordination", "Handshake"),
        ("grpc.health.v1.Health", "Check"),
    ] {
        let checked = check_method(service, method, None, &HeaderMap::new()).await;
        checked.unwrap();
    }
}

#[compio::test]
async fn test_new_grpc_ins_id_verify_interceptors_unary_rejects_uninitialized_server() {
    let metadata = with_instance_ids(&["instance-1"]);
    let status = check_method(SERVICE, METHOD, None, &metadata).await;
    let status = status.unwrap_err();

    assert_eq!(
        format!("{status:?}"),
        format!("{:?}", Status::from(ProtocolError::NotInitialized))
    );
}

#[compio::test]
async fn test_check_instance_id_messages() {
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
        let status =
            check_method(SERVICE, METHOD, Some("instance-1"), &with_instance_ids(ids)).await;
        assert_eq!(status.unwrap_err().message(), message, "{ids:?}");
    }
}

/// As in Go, whose interceptors leave out the other methods of the health service
/// only: `List` needs the id.
#[compio::test]
async fn test_check_instance_id_skips_health_watch() {
    let health = async |method, bound| {
        let checked = check_method("grpc.health.v1.Health", method, bound, &HeaderMap::new()).await;
        checked.map_err(|status| status.code())
    };
    assert_eq!(health("Watch", None).await, Ok(()));
    assert_eq!(health("List", None).await, Err(Code::Unavailable));
    assert_eq!(health("List", Some("a")).await, Err(Code::Unauthenticated));
}

#[compio::test]
async fn test_check_instance_id_binds_nothing_to_an_empty_one() {
    // An empty id in the MANIFEST, which Go never writes, is no instance
    let status = check_method(SERVICE, METHOD, Some(""), &with_instance_ids(&[""])).await;
    let status = status.unwrap_err();

    assert_eq!(
        format!("{status:?}"),
        format!("{:?}", Status::from(ProtocolError::NotInitialized))
    );
}

#[compio::test]
async fn test_check_instance_id_quotes_an_unexpected_one() {
    let mut metadata = HeaderMap::new();
    metadata.insert(
        METADATA_INSTANCE_ID,
        HeaderValue::from_bytes(b"\xffa\"b").unwrap(),
    );

    let status = check_method(SERVICE, METHOD, Some("a"), &metadata).await;
    let status = status.unwrap_err();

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

/// The check of a call that goes on allocates nothing: the layer allocates as much for one that it
/// doesn't check.
#[compio::test]
#[cfg(not(target_env = "msvc"))]
async fn test_check_instance_id_allocates_nothing() {
    let headers = with_instance_ids(&["cluster-a"]);
    let mut allocated = [0; 2];
    let paths = [
        "/grpc.health.v1.Health/Check",
        "/replication.OxiaLogReplication/Replicate",
    ];
    for (path, allocated) in paths.into_iter().zip(&mut allocated) {
        let status;
        (status, *allocated) = check(path, Some("cluster-a"), &headers).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
    }
    assert_eq!(allocated[0], allocated[1]);
}

/// Only the exact path of a method goes unchecked.
#[compio::test]
async fn test_check_instance_id_of_almost_an_unchecked_method() {
    for path in [
        "//replication.OxiaCoordination/Handshake",
        "/replication.OxiaCoordination/Handshake/",
        "/replication.OxiaCoordination//Handshake",
        "/x/replication.OxiaCoordination/Handshake",
        "/x.replication.OxiaCoordination/Handshake",
        "/replication.OxiaCoordination/handshake",
    ] {
        let (status, _) = check(path, Some("cluster-a"), &HeaderMap::new()).await;
        assert_eq!(status.code(), Code::Unauthenticated, "{path}");
    }
}

/// A server that closes refuses the calls for a shard, and lets the others in.
#[compio::test]
async fn test_a_server_that_closes_refuses_the_calls_for_a_shard() {
    struct Closing;
    impl ServerInstance for Closing {
        fn instance_id(&self) -> Option<&str> {
            Some("instance-1")
        }

        fn is_closing(&self) -> bool {
            true
        }
    }
    let fields = [
        (":authority", &b"localhost:6649"[..]),
        (METADATA_INSTANCE_ID, &b"instance-1"[..]),
    ];
    let check = async |path| admit(InstanceControl(Closing), path, &fields).await.0;

    let status = check("/replication.OxiaCoordination/NewTerm").await;
    let refused = ProtocolError::from_status(&status);
    assert_eq!(refused, Some(ProtocolError::ResourceUnavailable));
    let status = check("/replication.OxiaCoordination/GetInfo").await;
    assert_eq!(status.code(), Code::Ok);
}
