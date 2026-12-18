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

use buffa::{EnumValue, Message};
use oxia_common::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{Status, WriteRequest};
use oxia_proto::proto::{
    ControlRequest, FeatureEnableRequest, LogEntryValue, RecordChecksumRequest, WriteRequests,
};
use oxia_proto::replication::LogEntry;

use super::*;
use crate::controller::statemachine::tests::{control_entry, write_entry};
use crate::db::tests::{get, get_value, put, puts, simulate};
use crate::db::{DbError, NoOpCallback};

#[test]
fn test_control_proposal_apply_returns_db_error() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let unsupported = EnumValue::from(i32::MAX);
        let request = ControlRequest {
            value: FeatureEnableRequest {
                features: vec![unsupported],
                ..Default::default()
            }
            .into(),
            ..Default::default()
        };
        let entry = control_entry(0, request);
        let proposal = Proposal::from_log_entry(&entry).unwrap();
        let err = proposal.apply(&db, &mut NoOpCallback).await.unwrap_err();
        assert!(
            matches!(&err, StateMachineError::Db(DbError::UnsupportedFeatures(features))
                if *features == [unsupported]),
            "{err}"
        );
        db.close().await.unwrap();
    });
}

#[test]
fn test_new_proposal_from_log_entry() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let mut write = write_entry(3, puts(vec![put("a", "v")]));
        write.timestamp = 7;
        let proposal = Proposal::from_log_entry(&write).unwrap();
        assert!(matches!(proposal, Proposal::Write(_)));
        assert_eq!((proposal.offset(), proposal.timestamp()), (3, 7));
        let response = proposal.apply(&db, &mut NoOpCallback).await.unwrap();
        assert_eq!(response.write_response.puts.len(), 1);
        assert_eq!(response.checksum, None);
        let a = get(&db, &get_value("a")).await.unwrap();
        assert_eq!(a.status.as_known(), Some(Status::OK));
        assert_eq!(a.value.as_deref(), Some(&b"v"[..]));

        let mut control = control_entry(
            4,
            ControlRequest {
                value: RecordChecksumRequest::default().into(),
                ..Default::default()
            },
        );
        control.timestamp = 8;
        let proposal = Proposal::from_log_entry(&control).unwrap();
        assert!(matches!(proposal, Proposal::Control(_)));
        assert_eq!((proposal.offset(), proposal.timestamp()), (4, 8));
        let response = proposal.apply(&db, &mut NoOpCallback).await.unwrap();
        assert_eq!(response.checksum, Some(db.checksum()));

        let requests = WriteRequests {
            writes: vec![WriteRequest::default(), WriteRequest::default()],
            ..Default::default()
        };
        let value = LogEntryValue {
            value: requests.into(),
            ..Default::default()
        };
        let entry = LogEntry {
            value: value.encode_to_vec(),
            ..Default::default()
        };
        let err = Proposal::from_log_entry(&entry).unwrap_err();
        assert!(
            matches!(err, StateMachineError::WriteRequestCount(2)),
            "{err}"
        );
        db.close().await.unwrap();
    });
}

#[test]
fn test_new_proposal_from_log_entry_invalid_bytes() {
    let entry = LogEntry {
        value: b"invalid-protobuf-bytes".to_vec(),
        ..Default::default()
    };
    let err = Proposal::from_log_entry(&entry).unwrap_err();
    assert!(matches!(err, StateMachineError::InvalidEntry(_)), "{err}");
}

#[test]
fn test_new_proposal_from_log_entry_unknown_type() {
    let err = Proposal::from_log_entry(&LogEntry::default()).unwrap_err();
    assert!(err.to_string().contains("unknown proposal type"), "{err}");
}
