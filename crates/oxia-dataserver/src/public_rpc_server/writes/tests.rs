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

use oxia_common::rpc::grpc::Code;
use oxia_proto::io::oxia::proto::v1::{DeleteRangeRequest, DeleteRequest, WriteRequest};

use super::validate_keys;
use crate::db::tests::{put, puts};

#[test]
fn test_write_request_validate_keys() {
    let invalid = b"\xff\xffoxia/term".to_vec();
    let range = |start: &[u8], end: &[u8]| WriteRequest {
        delete_ranges: vec![DeleteRangeRequest {
            start_inclusive: start.to_vec(),
            end_exclusive: end.to_vec(),
            ..DeleteRangeRequest::default()
        }],
        ..WriteRequest::default()
    };
    let delete = |key: &[u8]| DeleteRequest {
        key: key.to_vec(),
        ..DeleteRequest::default()
    };

    assert_eq!(validate_keys(&WriteRequest::default()), Ok(()));
    let valid = WriteRequest {
        puts: vec![put("a/b", "v"), put("键", "v")],
        deletes: vec![delete(b"a")],
        ..range(b"a", b"b")
    };
    assert_eq!(validate_keys(&valid), Ok(()));

    let invalid_requests = [
        puts(vec![put(&invalid, "v")]),
        WriteRequest {
            deletes: vec![delete(&invalid)],
            ..WriteRequest::default()
        },
        range(&invalid, b"b"),
        range(b"a", &invalid),
    ];
    for request in invalid_requests {
        let status = validate_keys(&request).unwrap_err();
        assert_eq!(status.code(), Code::InvalidArgument, "{}", status.message());
        assert!(status.message().contains("not valid UTF-8"), "{status}");
    }
}
