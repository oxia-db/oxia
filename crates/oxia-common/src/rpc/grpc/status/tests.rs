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

/// A detail that holds `value` as a message of the type at `type_url`.
fn detail(type_url: &str, value: &[u8]) -> Any {
    Any {
        type_url: type_url.to_owned(),
        value: Bytes::copy_from_slice(value),
        ..Default::default()
    }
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
/// out.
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
