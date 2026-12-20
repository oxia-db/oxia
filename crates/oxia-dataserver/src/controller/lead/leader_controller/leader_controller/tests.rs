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

use buffa::Message;

use crate::controller::lead::leader_controller::leader_controller::NO_OP_VALUE;
use oxia_proto::io::oxia::proto::v1::WriteRequest;
use oxia_proto::proto::{LogEntryValue, WriteRequests};

#[test]
fn test_no_op_value_is_a_write_without_operations() {
    let value = LogEntryValue::decode_from_slice(NO_OP_VALUE).unwrap();
    let expected = LogEntryValue {
        value: WriteRequests {
            writes: vec![WriteRequest::default()],
            ..WriteRequests::default()
        }
        .into(),
        ..LogEntryValue::default()
    };
    assert_eq!(value, expected);
}
