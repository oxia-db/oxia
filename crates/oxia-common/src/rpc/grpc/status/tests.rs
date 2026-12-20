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

#[cfg(not(target_env = "msvc"))]
use oxia_runtime::allocation::allocated_bytes;

use super::*;

/// Every code, with its number and its name, as grpc-go 1.85's
/// `codes.Code` printed them.
const GO_CODES: &[(Code, u32, &str)] = &[
    (Code::Ok, 0, "OK"),
    (Code::Canceled, 1, "Canceled"),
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

/// Messages, and their `grpc-message`, as a run of grpc-go 1.85's
/// `encodeGrpcMessage` wrote them.
const GO_ENCODED_MESSAGES: &[(&str, &str)] = &[
    ("", ""),
    ("key not found", "key not found"),
    ("%", "%25"),
    ("a%b", "a%25b"),
    ("~", "~"),
    (" ", " "),
    ("\u{1f}", "%1F"),
    ("\u{7f}", "%7F"),
    ("\t", "%09"),
    ("\n", "%0A"),
    ("\r\n", "%0D%0A"),
    ("\0", "%00"),
    ("\u{e9}", "%C3%A9"),
    ("\u{2603}", "%E2%98%83"),
    ("\u{1f600}", "%F0%9F%98%80"),
    ("\u{fffd}", "%EF%BF%BD"),
    ("\u{2028}", "%E2%80%A8"),
    ("\u{80}", "%C2%80"),
    ("oxia \u{2028} x%", "oxia %E2%80%A8 x%25"),
];

#[test]
fn test_code_numbers_and_names() {
    for &(code, number, name) in GO_CODES {
        assert_eq!(code as u32, number, "{name}");
        assert_eq!(code.to_string(), name);
    }
}

#[test]
fn test_status_display() {
    let status = Status::new(Code::NotFound, "key not found");
    assert_eq!(status.code(), Code::NotFound);
    assert_eq!(status.message(), "key not found");
    assert_eq!(
        status.to_string(),
        "rpc error: code = NotFound desc = key not found"
    );
    assert_eq!(
        Status::new(Code::Internal, "").to_string(),
        "rpc error: code = Internal desc = "
    );
}

/// A status takes details after those that it has, but not a status of
/// `Code::Ok`, which grpc-go's `WithDetails` refuses to detail.
#[test]
fn test_status_with_detail() {
    let first = detail("a/b", &[1]);
    let second = detail("c/d", &[2]);
    let status = Status::new(Code::Aborted, "x")
        .with_detail(first.clone())
        .with_detail(second.clone());
    assert_eq!(status.details(), [first.clone(), second]);
    assert!(Status::new(Code::Aborted, "x").details().is_empty());
    assert!(
        Status::new(Code::Ok, "")
            .with_detail(first)
            .details()
            .is_empty()
    );
}

/// A status with details has the `google.rpc.Status` of its code, its message
/// and its details, in base64 without padding. The tests of Oxia's errors
/// check the values against Go's.
#[test]
fn test_encode_details() {
    assert_eq!(encode_details(&Status::new(Code::Aborted, "x")), None);
    let detail = detail("a/b", &[1, 2]);
    let status = Status::new(Code::Aborted, "x").with_detail(detail.clone());
    let encoded = encode_details(&status).unwrap();
    // Sixteen bytes, which base64 with padding would end with "=="
    let bytes = STANDARD_NO_PAD.decode(&encoded).unwrap();
    assert_eq!(bytes.len(), 16);
    let decoded = oxia_proto::google::rpc::Status::decode_from_slice(&bytes).unwrap();
    assert_eq!(decoded.code, Code::Aborted as i32);
    assert_eq!(decoded.message, "x");
    assert_eq!(decoded.details, [detail]);
}

#[test]
fn test_encode_message() {
    for &(message, encoded) in GO_ENCODED_MESSAGES {
        assert_eq!(encode_message(message), encoded, "{message:?}");
    }
}

#[test]
#[cfg(not(target_env = "msvc"))]
fn test_encode_message_borrows_a_printable_message() {
    let message = "oxia: key not found ~ !";
    let (n, encoded) = allocated_bytes(|| encode_message(black_box(message)));
    assert_eq!(n, 0);
    assert!(matches!(encoded, Cow::Borrowed(m) if m == message));
}

/// A detail that holds `value` as a message of the type at `type_url`.
fn detail(type_url: &str, value: &[u8]) -> Any {
    Any {
        type_url: type_url.to_owned(),
        value: Bytes::copy_from_slice(value),
        ..Default::default()
    }
}

#[test]
fn test_decode_message() {
    for &(message, encoded) in GO_ENCODED_MESSAGES {
        assert_eq!(decode_message(encoded.as_bytes()), message, "{encoded:?}");
    }
    for (value, decoded) in [
        ("", ""),
        ("100%", "100%"),
        ("100%2", "100%2"),
        ("%zz", "%zz"),
        ("%FF", "\u{fffd}"),
    ] {
        assert_eq!(decode_message(value.as_bytes()), decoded, "{value:?}");
    }
}

#[test]
fn test_decode_details() {
    let detail = detail("a/b", &[1, 2]);
    let status = Status::new(Code::Aborted, "x").with_detail(detail);
    let encoded = encode_details(&status).unwrap();
    let encoded = encoded.as_bytes();
    let decoded = decode_details(Code::Aborted, "y".to_owned(), &[encoded]);
    assert_eq!(decoded, status);
    let plain = Status::new(Code::Aborted, "y");
    for details in [&[][..], &[encoded, encoded], &[b"a"], &[b"AAAA"]] {
        let decoded = decode_details(Code::Aborted, "y".to_owned(), details);
        assert_eq!(decoded, plain, "{details:?}");
    }
    let mismatch = decode_details(Code::NotFound, "y".to_owned(), &[encoded]);
    assert_eq!(mismatch.code(), Code::Internal);
    assert!(
        mismatch
            .message()
            .starts_with("grpc-status-details-bin mismatch: grpc-status=NotFound"),
        "{mismatch}"
    );
}

#[test]
fn test_code_of() {
    for &(code, number, _) in GO_CODES {
        assert_eq!(code_of(number), code);
    }
    assert_eq!(code_of(17), Code::Unknown);
    assert_eq!(code_of(u32::MAX), Code::Unknown);
}

/// A status goes to grpc-compio and back with its code, its message and its
/// details; details that aren't the `google.rpc.Status` of its code are left
/// out, as `decode_details` leaves out those that don't decode.
#[test]
fn test_status_from_compio() {
    let plain = Status::new(Code::Aborted, "x");
    assert_eq!(Status::from_compio(plain.clone().into_compio()), plain);
    let detailed = plain.clone().with_detail(detail("a/b", &[1, 2]));
    assert_eq!(
        Status::from_compio(detailed.clone().into_compio()),
        detailed
    );

    let of_another_code = Status::new(Code::NotFound, "x").with_detail(detail("a/b", &[1]));
    let details = of_another_code.into_compio().details().to_vec();
    for details in [details, b"\xff".to_vec()] {
        let code = grpc_compio::Code::from_i32(Code::Aborted as i32);
        let status = grpc_compio::Status::with_details(code, "x", Bytes::from(details));
        assert_eq!(Status::from_compio(status), plain);
    }
}
