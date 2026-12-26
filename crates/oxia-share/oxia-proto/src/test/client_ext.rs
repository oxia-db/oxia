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

use super::InvalidKey;
use crate::io::oxia::proto::v1::{DeleteRangeRequest, DeleteRequest, PutRequest, WriteRequest};

#[test]
fn test_write_request_validate_keys() {
    let invalid = b"\xff\xffoxia/term";
    let put = |key: &[u8]| PutRequest {
        key: key.to_vec(),
        ..PutRequest::default()
    };
    let delete = |key: &[u8]| DeleteRequest {
        key: key.to_vec(),
        ..DeleteRequest::default()
    };
    let range = |start: &[u8], end: &[u8]| DeleteRangeRequest {
        start_inclusive: start.to_vec(),
        end_exclusive: end.to_vec(),
        ..DeleteRangeRequest::default()
    };

    assert_eq!(WriteRequest::default().validate_keys(), Ok(()));
    let valid = WriteRequest {
        puts: vec![put(b"a/b"), put("键".as_bytes())],
        deletes: vec![delete(b"a")],
        delete_ranges: vec![range(b"a", b"b")],
        ..WriteRequest::default()
    };
    assert_eq!(valid.validate_keys(), Ok(()));

    let quoted = r#""\xff\xffoxia/term""#;
    let refused = |request: &WriteRequest, message: &str| {
        let error = request.validate_keys().unwrap_err();
        assert_eq!(error.to_string(), message);
        error
    };
    let request = WriteRequest {
        puts: vec![put(b"a"), put(invalid)],
        ..valid.clone()
    };
    let error = refused(&request, &format!("put key is not valid UTF-8: {quoted}"));
    assert_eq!(error, InvalidKey::Put(invalid.to_vec()));
    let request = WriteRequest {
        deletes: vec![delete(invalid)],
        ..valid.clone()
    };
    refused(
        &request,
        &format!("delete key is not valid UTF-8: {quoted}"),
    );
    for (start, end, bounds) in [
        (&invalid[..], &b"b"[..], format!(r#"[{quoted}, "b")"#)),
        (b"a", invalid, format!(r#"["a", {quoted})"#)),
    ] {
        let request = WriteRequest {
            delete_ranges: vec![range(b"a", b"b"), range(start, end)],
            ..valid.clone()
        };
        let message = format!("delete range bound is not valid UTF-8: {bounds}");
        refused(&request, &message);
    }
}
