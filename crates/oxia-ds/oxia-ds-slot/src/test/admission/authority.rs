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

use oxia_error::Code;
use oxia_proto::io::oxia::proto::v1::ShardAssignments;

use super::*;
use crate::tests::local::admit;

/// The check of a call that goes on allocates nothing: the layer allocates as much without it.
#[compio::test]
#[cfg(not(target_env = "msvc"))]
async fn test_check_authority_allocates_nothing() {
    let assignments = assignments_allowing(&[AUTHORITY]);
    let mut allocated = [0; 2];
    for (validate, allocated) in [false, true].into_iter().zip(&mut allocated) {
        let layer = AuthorityControl {
            assignments: Rc::clone(&assignments),
            validate,
        };
        let fields = [(":authority", AUTHORITY.as_bytes())];
        let status;
        (status, *allocated) = admit(layer, READ, &fields).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
    }
    assert_eq!(allocated[0], allocated[1]);
}

const READ: &str = "/io.oxia.proto.v1.OxiaClient/Read";

/// The authority that the assignments of the tests allow.
const AUTHORITY: &str = "expected-host:6648";

#[compio::test]
async fn test_validate_authority_rejects_wrong_authority() {
    let assignments = assignments_allowing(&[AUTHORITY]);

    let refused = check_authority(&assignments, Some("wrong-host:6648")).await;

    let message = r#"oxia: unexpected authority "wrong-host:6648""#;
    assert_refused(refused, Code::PermissionDenied, message);
}

/// As Go's `HasAuthority`, the authority must be one of the allowed ones,
/// byte for byte: a short name, an IP, another port or another case of an
/// allowed one is refused, until the coordinator allows it, e.g. with
/// `allowExtraAuthorities`.
#[compio::test]
async fn test_validate_authority_matches_the_allowed_authorities_exactly() {
    let fqdn = "chaos-beta-0.chaos-beta-svc.oxia-chaos.svc.cluster.local:6648";
    let assignments = assignments_allowing(&[fqdn]);
    check_authority(&assignments, Some(fqdn)).await.unwrap();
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
        let refused = check_authority(&assignments, Some(authority)).await;
        let message = format!("oxia: unexpected authority {authority:?}");
        assert_refused(refused, Code::PermissionDenied, &message);
    }

    let assignments = assignments_allowing(&[fqdn, "chaos-beta-0:6648", "10.244.0.7:6648"]);
    for authority in ["chaos-beta-0:6648", "10.244.0.7:6648"] {
        check_authority(&assignments, Some(authority))
            .await
            .unwrap();
    }
}

#[compio::test]
async fn test_validate_authority_returns_not_initialized_before_assignments_ready() {
    let assignments = Rc::new(SlotAssignments::new());

    let status = check_authority(&assignments, Some(AUTHORITY)).await;
    let status = status.unwrap_err();

    let expected = Status::from(ProtocolError::NotInitialized);
    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(format!("{status:?}"), format!("{expected:?}"));
}

#[compio::test]
async fn test_validate_authority_rejects_missing_authority() {
    let refused = check_authority(&assignments_allowing(&[]), None).await;

    let message = "oxia: invalid authority: authority not identified";
    assert_refused(refused, Code::InvalidArgument, message);
}

#[compio::test]
async fn test_validate_authority_rejects_invalid_authority() {
    let assignments = assignments_allowing(&["https://evil:6649"]);

    let refused = check_authority(&assignments, Some("https://evil:6649")).await;

    let message = r#"oxia: invalid authority: authority address "https://evil:6649" must not contain a scheme"#;
    assert_refused(refused, Code::InvalidArgument, message);
}

/// What the layer makes of a call that was sent to `authority`. HTTP/2 takes no authority that isn't
/// one in `:authority`: such a call has it in `host`, which counts without the other. grpc-compio
/// refuses a call without both, and one whose `host` isn't text has no authority.
async fn check_authority(
    assignments: &Rc<SlotAssignments>,
    authority: Option<&str>,
) -> Result<(), Status> {
    let layer = AuthorityControl {
        assignments: Rc::clone(assignments),
        validate: true,
    };
    let field = match authority {
        Some(authority) if !authority.contains("://") => (":authority", authority.as_bytes()),
        Some(authority) => ("host", authority.as_bytes()),
        None => ("host", &b"\xff"[..]),
    };
    match admit(layer, READ, &[field]).await {
        (status, _) if status.code() == Code::Ok => Ok(()),
        (status, _) => Err(status),
    }
}

#[track_caller]
fn assert_refused(refused: Result<(), Status>, code: Code, message: &str) {
    let status = refused.unwrap_err();
    assert_eq!((status.code(), status.message()), (code, message));
}

/// The assignments of a slot, which allow `authorities`.
fn assignments_allowing(authorities: &[&str]) -> Rc<SlotAssignments> {
    let message = ShardAssignments {
        allowed_authorities: authorities.iter().map(|a| a.as_bytes().to_vec()).collect(),
        ..Default::default()
    };
    let assignments = SlotAssignments::new();
    assignments.update(Arc::new(message.into()));
    Rc::new(assignments)
}
