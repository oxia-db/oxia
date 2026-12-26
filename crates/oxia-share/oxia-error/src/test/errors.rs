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

use base64::Engine;
use base64::engine::general_purpose::STANDARD_NO_PAD;

use super::*;

/// Each error, with the code, the text and the `grpc-status-details-bin` of
/// the status that a run of Go's `IntoGrpcStatusError` gave it.
const GO_STATUSES: [(ProtocolError, Code, &str, &str); 14] = [
    (
        ProtocolError::Aborted,
        Code::Aborted,
        "oxia: operation was aborted",
        "CAoSG294aWE6IG9wZXJhdGlvbiB3YXMgYWJvcnRlZBo+Cih0eXBlLmdvb2dsZWFwaXMuY29tL2dvb2dsZS5ycGMuRXJyb3JJbmZvEhIKB0FCT1JURUQSB294aWEuaW8",
    ),
    (
        ProtocolError::InvalidSessionTimeout,
        Code::InvalidArgument,
        "oxia: invalid session timeout",
        "CAMSHW94aWE6IGludmFsaWQgc2Vzc2lvbiB0aW1lb3V0Gk4KKHR5cGUuZ29vZ2xlYXBpcy5jb20vZ29vZ2xlLnJwYy5FcnJvckluZm8SIgoXSU5WQUxJRF9TRVNTSU9OX1RJTUVPVVQSB294aWEuaW8",
    ),
    (
        ProtocolError::SessionNotFound,
        Code::NotFound,
        "oxia: session not found",
        "CAUSF294aWE6IHNlc3Npb24gbm90IGZvdW5kGkgKKHR5cGUuZ29vZ2xlYXBpcy5jb20vZ29vZ2xlLnJwYy5FcnJvckluZm8SHAoRU0VTU0lPTl9OT1RfRk9VTkQSB294aWEuaW8",
    ),
    (
        ProtocolError::NamespaceNotFound,
        Code::NotFound,
        "oxia: namespace not found",
        "CAUSGW94aWE6IG5hbWVzcGFjZSBub3QgZm91bmQaSgoodHlwZS5nb29nbGVhcGlzLmNvbS9nb29nbGUucnBjLkVycm9ySW5mbxIeChNOQU1FU1BBQ0VfTk9UX0ZPVU5EEgdveGlhLmlv",
    ),
    (
        ProtocolError::ShardNotFound,
        Code::NotFound,
        "oxia: shard not found",
        "CAUSFW94aWE6IHNoYXJkIG5vdCBmb3VuZBpGCih0eXBlLmdvb2dsZWFwaXMuY29tL2dvb2dsZS5ycGMuRXJyb3JJbmZvEhoKD1NIQVJEX05PVF9GT1VORBIHb3hpYS5pbw",
    ),
    (
        ProtocolError::InvalidTerm,
        Code::FailedPrecondition,
        "oxia: invalid term",
        "CAkSEm94aWE6IGludmFsaWQgdGVybRpDCih0eXBlLmdvb2dsZWFwaXMuY29tL2dvb2dsZS5ycGMuRXJyb3JJbmZvEhcKDElOVkFMSURfVEVSTRIHb3hpYS5pbw",
    ),
    (
        ProtocolError::InvalidStatus,
        Code::FailedPrecondition,
        "oxia: invalid status",
        "CAkSFG94aWE6IGludmFsaWQgc3RhdHVzGkUKKHR5cGUuZ29vZ2xlYXBpcy5jb20vZ29vZ2xlLnJwYy5FcnJvckluZm8SGQoOSU5WQUxJRF9TVEFUVVMSB294aWEuaW8",
    ),
    (
        ProtocolError::NotificationsNotEnabled,
        Code::FailedPrecondition,
        "oxia: notifications not enabled on namespace",
        "CAkSLG94aWE6IG5vdGlmaWNhdGlvbnMgbm90IGVuYWJsZWQgb24gbmFtZXNwYWNlGlAKKHR5cGUuZ29vZ2xlYXBpcy5jb20vZ29vZ2xlLnJwYy5FcnJvckluZm8SJAoZTk9USUZJQ0FUSU9OU19OT1RfRU5BQkxFRBIHb3hpYS5pbw",
    ),
    (
        ProtocolError::NodeIsNotMember,
        Code::Aborted,
        "oxia: node is not a member",
        "CAoSGm94aWE6IG5vZGUgaXMgbm90IGEgbWVtYmVyGkkKKHR5cGUuZ29vZ2xlYXBpcy5jb20vZ29vZ2xlLnJwYy5FcnJvckluZm8SHQoSTk9ERV9JU19OT1RfTUVNQkVSEgdveGlhLmlv",
    ),
    (
        ProtocolError::NodeIsNotLeader,
        Code::Aborted,
        "oxia: node is not leader",
        "CAoSGG94aWE6IG5vZGUgaXMgbm90IGxlYWRlchpJCih0eXBlLmdvb2dsZWFwaXMuY29tL2dvb2dsZS5ycGMuRXJyb3JJbmZvEh0KEk5PREVfSVNfTk9UX0xFQURFUhIHb3hpYS5pbw",
    ),
    (
        ProtocolError::NotInitialized,
        Code::Unavailable,
        "oxia: server not initialized yet",
        "CA4SIG94aWE6IHNlcnZlciBub3QgaW5pdGlhbGl6ZWQgeWV0GkYKKHR5cGUuZ29vZ2xlYXBpcy5jb20vZ29vZ2xlLnJwYy5FcnJvckluZm8SGgoPTk9UX0lOSVRJQUxJWkVEEgdveGlhLmlv",
    ),
    (
        ProtocolError::ResourceConflict,
        Code::FailedPrecondition,
        "oxia: resource conflict",
        "CAkSF294aWE6IHJlc291cmNlIGNvbmZsaWN0GkgKKHR5cGUuZ29vZ2xlYXBpcy5jb20vZ29vZ2xlLnJwYy5FcnJvckluZm8SHAoRUkVTT1VSQ0VfQ09ORkxJQ1QSB294aWEuaW8",
    ),
    (
        ProtocolError::ResourceUnavailable,
        Code::Unavailable,
        "oxia: resource unavailable",
        "CA4SGm94aWE6IHJlc291cmNlIHVuYXZhaWxhYmxlGksKKHR5cGUuZ29vZ2xlYXBpcy5jb20vZ29vZ2xlLnJwYy5FcnJvckluZm8SHwoUUkVTT1VSQ0VfVU5BVkFJTEFCTEUSB294aWEuaW8",
    ),
    (
        ProtocolError::UnsupportedFeatures,
        Code::FailedPrecondition,
        "oxia: unsupported features",
        "CAkSGm94aWE6IHVuc3VwcG9ydGVkIGZlYXR1cmVzGksKKHR5cGUuZ29vZ2xlYXBpcy5jb20vZ29vZ2xlLnJwYy5FcnJvckluZm8SHwoUVU5TVVBQT1JURURfRkVBVFVSRVMSB294aWEuaW8",
    ),
];

/// The `grpc-status-details-bin` of the status that a run of Go gave
/// `ErrNodeIsNotLeader` with `WithLeaderHint(1, "leader:6648")`.
const GO_LEADER_HINT: &str = "CAoSGG94aWE6IG5vZGUgaXMgbm90IGxlYWRlchpsCih0eXBlLmdvb2dsZWFwaXMuY29tL2dvb2dsZS5ycGMuRXJyb3JJbmZvEkAKEk5PREVfSVNfTk9UX0xFQURFUhIHb3hpYS5pbxoKCgVzaGFyZBIBMRoVCgZsZWFkZXISC2xlYWRlcjo2NjQ4";

/// As `GO_LEADER_HINT`, with `WithLeaderHint(-7, "l")`.
const GO_LEADER_HINT_OF_A_NEGATIVE_SHARD: &str = "CAoSGG94aWE6IG5vZGUgaXMgbm90IGxlYWRlchpjCih0eXBlLmdvb2dsZWFwaXMuY29tL2dvb2dsZS5ycGMuRXJyb3JJbmZvEjcKEk5PREVfSVNfTk9UX0xFQURFUhIHb3hpYS5pbxoLCgVzaGFyZBICLTcaCwoGbGVhZGVyEgFs";

/// As `GO_LEADER_HINT`, of `errors.Wrapf(ErrInvalidSessionTimeout,
/// "timeoutMs=%d", 1000)`.
const GO_WRAPPED: &str = "CAMSLXRpbWVvdXRNcz0xMDAwOiBveGlhOiBpbnZhbGlkIHNlc3Npb24gdGltZW91dBpOCih0eXBlLmdvb2dsZWFwaXMuY29tL2dvb2dsZS5ycGMuRXJyb3JJbmZvEiIKF0lOVkFMSURfU0VTU0lPTl9USU1FT1VUEgdveGlhLmlv";

/// As `GO_LEADER_HINT`, of `status.ProtocolError(codes.InvalidArgument, "invalid")`.
const GO_UNKNOWN_REASON: &str = "CAMSB2ludmFsaWQaPgoodHlwZS5nb29nbGVhcGlzLmNvbS9nb29nbGUucnBjLkVycm9ySW5mbxISCgdVTktOT1dOEgdveGlhLmlv";

/// As `GO_LEADER_HINT`, of the status of `GO_LEADER_HINT` given to
/// `IntoGrpcStatusError` again.
const GO_UNKNOWN_REASON_AFTER_LEADER_HINT: &str = "CAoSGG94aWE6IG5vZGUgaXMgbm90IGxlYWRlchpsCih0eXBlLmdvb2dsZWFwaXMuY29tL2dvb2dsZS5ycGMuRXJyb3JJbmZvEkAKEk5PREVfSVNfTk9UX0xFQURFUhIHb3hpYS5pbxoKCgVzaGFyZBIBMRoVCgZsZWFkZXISC2xlYWRlcjo2NjQ4Gj4KKHR5cGUuZ29vZ2xlYXBpcy5jb20vZ29vZ2xlLnJwYy5FcnJvckluZm8SEgoHVU5LTk9XThIHb3hpYS5pbw";

/// Statuses of the code Aborted and the message "x", with details made by
/// hand, as `grpc-status-details-bin` carried them, and the error that a run
/// of Go's `FromGrpcError` found in each.
const GO_DETAILS: [(&str, &str, Option<ProtocolError>); 8] = [
    (
        "a RetryInfo, then an ErrorInfo",
        "CAoSAXgaMAoodHlwZS5nb29nbGVhcGlzLmNvbS9nb29nbGUucnBjLlJldHJ5SW5mbxIECgIQARpJCih0eXBlLmdvb2dsZWFwaXMuY29tL2dvb2dsZS5ycGMuRXJyb3JJbmZvEh0KEk5PREVfSVNfTk9UX0xFQURFUhIHb3hpYS5pbw",
        Some(ProtocolError::NodeIsNotLeader),
    ),
    (
        "an ErrorInfo at example.com/x/google.rpc.ErrorInfo",
        "CAoSAXgaQwoiZXhhbXBsZS5jb20veC9nb29nbGUucnBjLkVycm9ySW5mbxIdChJOT0RFX0lTX05PVF9MRUFERVISB294aWEuaW8",
        Some(ProtocolError::NodeIsNotLeader),
    ),
    (
        "an ErrorInfo at google.rpc.ErrorInfo",
        "CAoSAXgaNQoUZ29vZ2xlLnJwYy5FcnJvckluZm8SHQoSTk9ERV9JU19OT1RfTEVBREVSEgdveGlhLmlv",
        Some(ProtocolError::NodeIsNotLeader),
    ),
    (
        "an ErrorInfo at google.rpc.ErrorInfo/",
        "CAoSAXgaNgoVZ29vZ2xlLnJwYy5FcnJvckluZm8vEh0KEk5PREVfSVNfTk9UX0xFQURFUhIHb3hpYS5pbw",
        None,
    ),
    (
        "an ErrorInfo that doesn't decode, then one that does",
        "CAoSAXgaLQoodHlwZS5nb29nbGVhcGlzLmNvbS9nb29nbGUucnBjLkVycm9ySW5mbxIB/xpGCih0eXBlLmdvb2dsZWFwaXMuY29tL2dvb2dsZS5ycGMuRXJyb3JJbmZvEhoKD05PVF9JTklUSUFMSVpFRBIHb3hpYS5pbw",
        Some(ProtocolError::NotInitialized),
    ),
    (
        "an ErrorInfo of the domain other.domain, then one of Oxia's",
        "CAoSAXgaTgoodHlwZS5nb29nbGVhcGlzLmNvbS9nb29nbGUucnBjLkVycm9ySW5mbxIiChJOT0RFX0lTX05PVF9MRUFERVISDG90aGVyLmRvbWFpbhpGCih0eXBlLmdvb2dsZWFwaXMuY29tL2dvb2dsZS5ycGMuRXJyb3JJbmZvEhoKD05PVF9JTklUSUFMSVpFRBIHb3hpYS5pbw",
        Some(ProtocolError::NotInitialized),
    ),
    (
        "an ErrorInfo of Oxia's with the reason NEW_REASON, then another",
        "CAoSAXgaQQoodHlwZS5nb29nbGVhcGlzLmNvbS9nb29nbGUucnBjLkVycm9ySW5mbxIVCgpORVdfUkVBU09OEgdveGlhLmlvGkYKKHR5cGUuZ29vZ2xlYXBpcy5jb20vZ29vZ2xlLnJwYy5FcnJvckluZm8SGgoPTk9UX0lOSVRJQUxJWkVEEgdveGlhLmlv",
        None,
    ),
    (
        "an ErrorInfo without a domain",
        "CAoSAXgaQAoodHlwZS5nb29nbGVhcGlzLmNvbS9nb29nbGUucnBjLkVycm9ySW5mbxIUChJOT0RFX0lTX05PVF9MRUFERVI",
        None,
    ),
];

#[test]
fn test_status_with_leader_hint() {
    for (shard, leader, go) in [
        (1, "leader:6648", GO_LEADER_HINT),
        (-7, "l", GO_LEADER_HINT_OF_A_NEGATIVE_SHARD),
    ] {
        let hint = LeaderHint { shard, leader };
        let status = ProtocolError::NodeIsNotLeader
            .status(ProtocolError::NodeIsNotLeader.to_string(), Some(hint));
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotLeader)
        );
        let details = encode_details(&status).unwrap();
        assert_eq!(decode_details(&details), decode_details(go), "{shard}");
        let metadata = &decode_details(&details).2[0].1.metadata;
        assert_eq!(metadata["shard"], shard.to_string());
        assert_eq!(metadata["leader"], leader);
    }
}

#[test]
fn test_status_with_an_empty_leader_hint() {
    let hint = LeaderHint {
        shard: 1,
        leader: "",
    };
    let status = ProtocolError::NodeIsNotLeader
        .status(ProtocolError::NodeIsNotLeader.to_string(), Some(hint));
    assert_eq!(
        format!("{status:?}"),
        format!("{:?}", Status::from(ProtocolError::NodeIsNotLeader))
    );
}

#[test]
fn test_status_of_each_error() {
    for (error, code, message, details) in GO_STATUSES {
        let status = Status::from(error);
        assert_eq!(status.code(), code, "{error:?}");
        assert_eq!(status.message(), message);
        assert_eq!(encode_details(&status).as_deref(), Some(details));
        assert_eq!(ProtocolError::from_status(&status), Some(error));
    }
}

/// An error that wraps one of Oxia's has its own text, and the other's code
/// and reason.
#[test]
fn test_status_of_an_error_that_wraps_one() {
    let message = "timeoutMs=1000: oxia: invalid session timeout";
    let status = ProtocolError::InvalidSessionTimeout.status(message, None);
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(status.message(), message);
    assert_eq!(encode_details(&status).as_deref(), Some(GO_WRAPPED));
    assert_eq!(
        ProtocolError::from_status(&status),
        Some(ProtocolError::InvalidSessionTimeout)
    );
}

#[test]
fn test_with_unknown_reason_keeps_the_code_and_the_message() {
    let status = with_unknown_reason(Status::new(Code::InvalidArgument, "invalid"));
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(status.message(), "invalid");
    assert_eq!(encode_details(&status).as_deref(), Some(GO_UNKNOWN_REASON));
}

/// The `ErrorInfo` of a status names none of Oxia's errors. Go's test gives
/// the status a leader hint too, which the data server gives only to
/// `ErrNodeIsNotLeader`.
#[test]
fn test_with_unknown_reason_adds_error_info() {
    let message = ProtocolError::NodeIsNotLeader.to_string();
    let status = with_unknown_reason(Status::new(Code::Aborted, &message));
    assert_eq!(status.code(), Code::Aborted);
    assert_eq!(status.message(), message);
    assert_eq!(ProtocolError::from_status(&status), None);
    let (_, _, infos) = decode_details(&encode_details(&status).unwrap());
    assert_eq!(infos.len(), 1);
    assert_eq!(infos[0].1.reason, "UNKNOWN");
    assert_eq!(infos[0].1.domain, "oxia.io");
    assert!(infos[0].1.metadata.is_empty());
}

/// A status that is one of Oxia's errors already gets a second `ErrorInfo`:
/// the clients read the first.
#[test]
fn test_with_unknown_reason_of_an_error_of_oxia() {
    let hint = LeaderHint {
        shard: 1,
        leader: "leader:6648",
    };
    let status = ProtocolError::NodeIsNotLeader
        .status(ProtocolError::NodeIsNotLeader.to_string(), Some(hint));
    let status = with_unknown_reason(status);
    assert_eq!(
        ProtocolError::from_status(&status),
        Some(ProtocolError::NodeIsNotLeader)
    );
    assert_eq!(
        decode_details(&encode_details(&status).unwrap()),
        decode_details(GO_UNKNOWN_REASON_AFTER_LEADER_HINT)
    );
}

#[test]
fn test_with_unknown_reason_leaves_an_ok_status() {
    let ok = Status::new(Code::Ok, "ok");
    assert_eq!(
        format!("{:?}", with_unknown_reason(ok.clone())),
        format!("{ok:?}")
    );
}

#[test]
fn test_from_status_skips_foreign_error_info() {
    let info = ErrorInfo {
        reason: "NODE_IS_NOT_LEADER".to_owned(),
        domain: "other.domain".to_owned(),
        ..Default::default()
    };
    let detail = Any {
        type_url: ErrorInfo::TYPE_URL.to_owned(),
        value: info.encode_to_bytes(),
        ..Default::default()
    };
    let status = write_details(
        Code::Aborted,
        &ProtocolError::NodeIsNotLeader.to_string(),
        vec![detail],
    );
    assert_eq!(ProtocolError::from_status(&status), None);
}

/// The `ErrorInfo` that the clients read, as Go's `FromGrpcError` finds it.
/// A status without details, as Go gives an error that is neither a status
/// nor one of Oxia's, is none of Oxia's errors.
#[test]
fn test_from_status_as_go_reads_it() {
    for (name, details, error) in GO_DETAILS {
        let go = decode_status(details);
        assert_eq!(
            (go.code, go.message.as_str()),
            (Code::Aborted as i32, "x"),
            "{name}"
        );
        let status = write_details(Code::Aborted, "x", go.details);
        assert_eq!(ProtocolError::from_status(&status), error, "{name}");
    }
    assert_eq!(
        ProtocolError::from_status(&Status::new(Code::Unknown, "other")),
        None
    );
}

/// Details that aren't the `google.rpc.Status` of the status's code are left
/// out, as grpc-go leaves them out.
#[test]
fn test_from_status_skips_the_details_of_another_code() {
    let of_another_code = Status::from(ProtocolError::ShardNotFound);
    for details in [of_another_code.details(), b"\xff"] {
        let details = details.to_vec().into();
        let status = Status::with_details(Code::Aborted, "x", details);
        assert_eq!(ProtocolError::from_status(&status), None);
    }
}

/// Every code, with its number and its name, as grpc-go 1.85's `codes.Code`
/// printed them.
#[test]
fn test_code_name() {
    let go_codes = [
        (Code::Ok, 0, "OK"),
        (Code::Cancelled, 1, "Canceled"),
        (Code::Unknown, 2, "Unknown"),
        (Code::InvalidArgument, 3, "InvalidArgument"),
        (Code::DeadlineExceeded, 4, "DeadlineExceeded"),
        (Code::NotFound, 5, "NotFound"),
        (Code::AlreadyExists, 6, "AlreadyExists"),
        (Code::PermissionDenied, 7, "PermissionDenied"),
        (Code::ResourceExhausted, 8, "ResourceExhausted"),
        (Code::FailedPrecondition, 9, "FailedPrecondition"),
        (Code::Aborted, 10, "Aborted"),
        (Code::OutOfRange, 11, "OutOfRange"),
        (Code::Unimplemented, 12, "Unimplemented"),
        (Code::Internal, 13, "Internal"),
        (Code::Unavailable, 14, "Unavailable"),
        (Code::DataLoss, 15, "DataLoss"),
        (Code::Unauthenticated, 16, "Unauthenticated"),
    ];
    for (code, number, name) in go_codes {
        assert_eq!(code as i32, number, "{name}");
        assert_eq!(code_name(code), name);
    }
}

/// The `google.rpc.Status` that `details`, a value of
/// `grpc-status-details-bin`, carries.
fn decode_status(details: &str) -> oxia_proto::google::rpc::Status {
    let bytes = STANDARD_NO_PAD.decode(details).unwrap();
    oxia_proto::google::rpc::Status::decode_from_slice(&bytes).unwrap()
}

/// The code, the message, and the type and `ErrorInfo` of each detail of the
/// `google.rpc.Status` in `details`, a value of `grpc-status-details-bin`:
/// the metadata of an `ErrorInfo` is a map, whose entries Go writes in any
/// order.
fn decode_details(details: &str) -> (i32, String, Vec<(String, ErrorInfo)>) {
    let status = decode_status(details);
    let infos = status
        .details
        .iter()
        .map(|detail| {
            let info = ErrorInfo::decode_from_slice(&detail.value).unwrap();
            (detail.type_url.clone(), info)
        })
        .collect();
    (status.code, status.message, infos)
}

/// The `grpc-status-details-bin` that a call ending with `status` carries:
/// the `google.rpc.Status` that grpc-compio sends, in base64 without padding,
/// as grpc-go writes it. None when the status has no details.
fn encode_details(status: &Status) -> Option<String> {
    let details = status.details();
    (!details.is_empty()).then(|| STANDARD_NO_PAD.encode(details))
}
