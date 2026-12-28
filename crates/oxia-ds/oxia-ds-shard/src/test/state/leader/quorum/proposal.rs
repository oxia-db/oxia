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

//! The tests of the values of the entries that a leader proposes.

use oxia_ds_db::tests::{put, puts};
use oxia_proto::proto::FeatureEnableRequest;
use oxia_proto::replication::Feature;

use super::*;

const SHARD: i64 = 3;
const OFFSET: i64 = 42;

/// The value of the entry of `proposal`, decoded.
fn value_of(proposal: Proposal) -> LogEntryValue {
    LogEntryValue::decode_from_slice(&proposal.into_value().at(SHARD, OFFSET)).unwrap()
}

/// The value of an entry of one write request, as every entry of a leader.
fn write_value(request: WriteRequest) -> LogEntryValue {
    LogEntryValue {
        value: WriteRequests {
            writes: vec![request],
            ..WriteRequests::default()
        }
        .into(),
        ..LogEntryValue::default()
    }
}

#[test]
fn test_write_proposal_to_log_entry() {
    let request = puts(vec![put("key1", "val1"), put("key2", "val2")]);
    let value = value_of(Proposal::Write(request.clone()));
    assert_eq!(value, write_value(request));
}

#[test]
fn test_control_proposal_to_log_entry() {
    let request = ControlRequest {
        value: FeatureEnableRequest {
            features: vec![Feature::FEATURE_DB_CHECKSUM.into()],
            ..FeatureEnableRequest::default()
        }
        .into(),
        ..ControlRequest::default()
    };
    let expected = LogEntryValue {
        value: request.clone().into(),
        ..LogEntryValue::default()
    };
    assert_eq!(value_of(Proposal::Control(request)), expected);
}

/// The id of a session is the offset of its entry.
#[test]
fn test_create_session_proposal_to_log_entry() {
    let metadata = SessionMetadata {
        timeout_ms: 5_000,
        identity: b"client".into(),
        ..SessionMetadata::default()
    };
    let mut key = Vec::new();
    session_key(OFFSET, &mut key);
    let expected = WriteRequest {
        shard: Some(SHARD),
        puts: vec![PutRequest {
            key,
            value: metadata.encode_to_vec(),
            ..PutRequest::default()
        }],
        ..WriteRequest::default()
    };
    let value = value_of(Proposal::CreateSession(metadata));
    assert_eq!(value, write_value(expected));
}

#[test]
fn test_no_op_value_is_a_write_without_operations() {
    assert_eq!(Proposal::NoOp.into_value().at(SHARD, OFFSET), NO_OP_VALUE);
    let value = value_of(Proposal::NoOp);
    assert_eq!(value, write_value(WriteRequest::default()));
}
