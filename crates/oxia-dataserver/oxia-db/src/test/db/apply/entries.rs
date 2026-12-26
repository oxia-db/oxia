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
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{
    DeleteRequest, PutRequest, Status, WriteRequest, WriteResponse,
};
use oxia_proto::proto::{ControlRequest, LogEntryValue, WriteRequests};
use oxia_proto::replication::LogEntry;
use roble::sim::SimFs;

use super::*;
use crate::tests::{
    NAMESPACE, apply, apply_answered, commit_offset, delete, get, get_value, key_exists, open, put,
    put_raw, put_statuses, puts, simulate, status_of, write_entry,
};
use crate::{Database, Db, DbError, INVALID_OFFSET};

/// A write applies as the follower receives it from the leader.
#[test]
fn test_apply_log_entry_write_request() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let entry = write_entry(0, puts(vec![put("follower-key", "follower-val")]));
        assert_eq!(apply(&mut db, &entry).await.unwrap(), Applied::Done);

        let response = get(&db, &get_value("follower-key")).await.unwrap();
        assert_eq!(response.status.as_known(), Some(Status::OK));
        assert_eq!(response.value.as_deref(), Some(&b"follower-val"[..]));
        db.close().await.unwrap();
    });
}

/// An entry whose value doesn't decode fails to apply.
#[test]
fn test_apply_log_entry_invalid_bytes() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let entry = LogEntry {
            term: 1,
            value: b"invalid-protobuf-bytes".to_vec(),
            ..Default::default()
        };
        let err = apply(&mut db, &entry).await.unwrap_err();
        assert!(
            matches!(err, DbError::InvalidEntry { offset: 0, .. }),
            "{err}"
        );
        let message = "the entry at offset 0 of the log doesn't decode: ";
        assert!(err.to_string().starts_with(message), "{err}");
        assert!(std::error::Error::source(&err).is_some());
        db.close().await.unwrap();
    });
}

/// A control request fails, and leaves the commit offset where it was.
#[test]
fn test_apply_log_entry_control_request_error() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let value = LogEntryValue {
            value: ControlRequest::default().into(),
            ..Default::default()
        };
        let entry = LogEntry {
            value: value.encode_to_vec(),
            ..write_entry(0, WriteRequest::default())
        };
        let err = apply(&mut db, &entry).await.unwrap_err();
        assert!(matches!(err, DbError::UnsupportedControlRequest), "{err}");
        assert_eq!(err.to_string(), "unsupported control request");
        assert_eq!(commit_offset(&db).await, INVALID_OFFSET);
        db.close().await.unwrap();
    });
}

/// A write that fails, here over a damaged record, fails the entry, which writes
/// nothing. Go's callback fails it.
#[test]
fn test_apply_log_entry_write_error() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        put_raw(&db, b"damaged", &[0xff]).await;
        let entry = write_entry(0, puts(vec![put("a", ""), put("damaged", "")]));
        let err = apply(&mut db, &entry).await.unwrap_err();
        assert!(
            matches!(&err, DbError::CorruptedRecord { key, .. } if key == b"damaged"),
            "{err}"
        );
        assert!(!key_exists(&db, b"a").await);
        assert_eq!(commit_offset(&db).await, INVALID_OFFSET);
        db.close().await.unwrap();
    });
}

/// An entry whose value holds no request fails to apply.
#[test]
fn test_apply_log_entry_unknown_type() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let entry = LogEntry {
            term: 1,
            ..Default::default()
        };
        let err = apply(&mut db, &entry).await.unwrap_err();
        assert!(matches!(err, DbError::UnknownEntryType));
        assert!(err.to_string().contains("unknown proposal type"), "{err}");
        assert!(std::error::Error::source(&err).is_none());
        db.close().await.unwrap();
    });
}

/// An entry without any write only records its offset, as applied, and answers
/// nothing. No leader appends one. Not in the Go tests.
#[test]
fn test_apply_log_entry_without_writes() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let mut response = WriteResponse::default();
        let entry = write_entry(0, puts(vec![put("a", "v")]));
        apply_answered(&mut db, &entry, &mut response)
            .await
            .unwrap();

        let entry = entry_of_writes(1, vec![]);
        let applied = apply_answered(&mut db, &entry, &mut response)
            .await
            .unwrap();
        assert_eq!(applied, Applied::Done);
        assert_eq!(response, WriteResponse::default());
        assert_eq!(commit_offset(&db).await, 1);
        db.close().await.unwrap();
    });
}

#[test]
fn test_apply_proposal_write() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let entry = write_entry(0, puts(vec![put("key1", "value1")]));
        let (applied, response) = answered(&mut db, &entry).await;
        assert_eq!(applied, Applied::Done);
        assert_eq!(put_statuses(&response), [Status::OK]);

        let read = get(&db, &get_value("key1")).await.unwrap();
        assert_eq!(read.status.as_known(), Some(Status::OK));
        assert_eq!(read.value.as_deref(), Some(&b"value1"[..]));
        db.close().await.unwrap();
    });
}

#[test]
fn test_apply_proposal_write_multiple_keys() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        answered(&mut db, &write_entry(0, puts(vec![put("a", "v1")]))).await;

        let request = WriteRequest {
            puts: vec![PutRequest {
                expected_version_id: Some(-1),
                ..put("b", "v2")
            }],
            deletes: vec![
                DeleteRequest {
                    expected_version_id: Some(-1),
                    ..delete("c")
                },
                delete("a"),
            ],
            ..Default::default()
        };
        let (_, response) = answered(&mut db, &write_entry(1, request)).await;
        assert_eq!(put_statuses(&response), [Status::OK]);
        let delete_statuses: Vec<_> = response
            .deletes
            .iter()
            .map(|delete| delete.status.as_known())
            .collect();
        assert_eq!(
            delete_statuses,
            [Some(Status::KEY_NOT_FOUND), Some(Status::OK)]
        );
        db.close().await.unwrap();
    });
}

#[test]
fn test_apply_proposal_then_apply_log_entry() {
    simulate(async move |stores| {
        let mut leader = stores.open(Encoder::Natural).await;
        let mut follower = open(&stores.factory, NAMESPACE, 2, Some(Encoder::Natural)).await;
        let entry = write_entry(0, puts(vec![put("sync-key", "sync-val")]));
        answered(&mut leader, &entry).await;
        apply(&mut follower, &entry).await.unwrap();

        let leader_read = get(&leader, &get_value("sync-key")).await.unwrap();
        let follower_read = get(&follower, &get_value("sync-key")).await.unwrap();
        assert_eq!(leader_read.status.as_known(), Some(Status::OK));
        assert_eq!(leader_read.status, follower_read.status);
        assert_eq!(leader_read.value, follower_read.value);
        leader.close().await.unwrap();
        follower.close().await.unwrap();
    });
}

/// The entry of a proposal applies at its offset and at its time, and answers its write. An entry
/// of several writes, which no leader appends, applies each, and answers the last, where Go refuses
/// the proposal.
#[test]
fn test_new_proposal_from_log_entry() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let mut write = write_entry(3, puts(vec![put("a", "v")]));
        write.timestamp = 7;
        let (applied, response) = answered(&mut db, &write).await;
        assert_eq!(applied, Applied::Done);
        assert_eq!(response.puts.len(), 1);
        let a = get(&db, &get_value("a")).await.unwrap();
        assert_eq!(a.status.as_known(), Some(Status::OK));
        assert_eq!(a.value.as_deref(), Some(&b"v"[..]));
        assert_eq!(a.version.created_timestamp, 7);
        assert_eq!(commit_offset(&db).await, 3);

        let writes = vec![
            puts(vec![put("b", "1"), put("c", "1")]),
            puts(vec![put("d", "2")]),
        ];
        let (applied, response) = answered(&mut db, &entry_of_writes(4, writes)).await;
        assert_eq!(applied, Applied::Done);
        assert_eq!(put_statuses(&response), [Status::OK]);
        assert_eq!(response.puts[0].version.version_id, 3);
        for key in ["b", "c", "d"] {
            assert_eq!(status_of(&db, key).await, Status::OK, "{key}");
        }
        assert_eq!(commit_offset(&db).await, 4);
        db.close().await.unwrap();
    });
}

/// Applies `entry` as the leader that proposed it, which answers its client with the
/// response.
async fn answered(db: &mut Db<SimFs>, entry: &LogEntry) -> (Applied, WriteResponse) {
    let mut response = WriteResponse::default();
    let applied = apply_answered(db, entry, &mut response).await.unwrap();
    (applied, response)
}

/// The entry at `offset` of the `writes`.
fn entry_of_writes(offset: i64, writes: Vec<WriteRequest>) -> LogEntry {
    let requests = WriteRequests {
        writes,
        ..Default::default()
    };
    let value = LogEntryValue {
        value: requests.into(),
        ..Default::default()
    };
    LogEntry {
        value: value.encode_to_vec(),
        ..write_entry(offset, WriteRequest::default())
    }
}
