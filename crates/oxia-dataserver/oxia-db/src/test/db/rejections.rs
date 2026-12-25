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
use crate::error::{DbError, Rejection};

/// The callback validates each put before it applies: once the feature that
/// validates the names of the secondary indexes is enabled, Go's
/// `FailureCallback` fails the puts with an index name that has a "/", a
/// sequential one too, before its key is generated, and before the put that
/// the callback would fail. The other puts of the write apply.
#[test]
fn test_db_secondary_index_name_validation() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let mut callback = FakeCallback::failure();
        let legacy = PutRequest {
            secondary_indexes: vec![index("tenant/users", "email")],
            ..put("legacy", "legacy")
        };
        let response = write_with(&db, &puts(vec![legacy]), 0, 0, &mut callback)
            .await
            .unwrap();
        assert_eq!(status(response.puts[0].status), Status::OK);

        let validation = Feature::FEATURE_SECONDARY_INDEX_NAME_VALIDATION;
        enable_features(&db, &[validation], 1).await.unwrap();

        let callback_put = PutRequest {
            secondary_indexes: vec![index("tenant/users", "email")],
            ..put(FAILURE_KEY, "invalid")
        };
        let sequence_put = PutRequest {
            partition_key: Some(b"sequence".to_vec()),
            sequence_key_delta: vec![1],
            secondary_indexes: vec![index("valid", "key"), index("invalid/name", "key")],
            ..put("sequence", "invalid")
        };
        let valid_put = PutRequest {
            secondary_indexes: vec![index("tenant", "users/email")],
            ..put("valid", "valid")
        };
        let request = puts(vec![callback_put, sequence_put, valid_put]);
        let response = write_with(&db, &request, 2, 0, &mut callback)
            .await
            .unwrap();
        let invalid = Status::INVALID_ARGUMENT;
        assert_eq!(
            put_results(&response),
            [(invalid, None), (invalid, None), (Status::OK, Some((1, 0)))]
        );
        // The sequential put has no key
        assert_eq!(response.puts[1].key, None);

        for key in [FAILURE_KEY, "sequence"] {
            assert_eq!(status_of(&db, key).await, Status::KEY_NOT_FOUND, "{key}");
        }
        for key in ["legacy", "valid"] {
            assert_eq!(status_of(&db, key).await, Status::OK, "{key}");
        }
        assert_eq!(db.read_commit_offset().await.unwrap(), 2);
        db.close().await.unwrap();
    });
}

/// A write request that can't be applied is rejected: it has no effect, and
/// only its offset is recorded, so that its log entry counts as applied. The
/// database stays the same as on a replica that dropped the request without
/// recording it, as a leader that answered the client with the error does.
#[test]
fn test_db_rejected_write() {
    Runtime::block_on_compio(|runtime| async move {
        let setup = puts(vec![
            put("a", "a"),
            PutRequest {
                partition_key: Some(b"s".to_vec()),
                sequence_key_delta: vec![1, 1],
                ..put("s", "s")
            },
            put("t-", "t"),
        ]);
        let next = puts(vec![put("b", "b")]);
        let sequential_key = |reason| Rejection::InvalidSequentialKey(reason);
        let cases = [
            (
                "missing-sequence-deltas",
                puts(vec![PutRequest {
                    partition_key: Some(b"s".to_vec()),
                    sequence_key_delta: vec![1],
                    ..put("s", "s")
                }]),
                sequential_key("missing sequence deltas"),
                "write rejected: invalid sequential key: missing sequence deltas",
            ),
            (
                // The last key of the prefix is "t-"
                "invalid-sequence-key",
                puts(vec![PutRequest {
                    partition_key: Some(b"t".to_vec()),
                    sequence_key_delta: vec![1],
                    ..put("t", "t")
                }]),
                sequential_key("a key is not part of the sequence"),
                "write rejected: invalid sequential key: a key is not part of the sequence",
            ),
            (
                // Without an end, the range reaches the notification batches
                "delete-range-without-end",
                WriteRequest {
                    delete_ranges: vec![delete_range("a", "")],
                    ..Default::default()
                },
                Rejection::InvalidSystemRecord {
                    key: b"__oxia/notifications/0000000000000000".to_vec(),
                },
                "write rejected: a write reads the notification record \
             __oxia/notifications/0000000000000000 as a record",
            ),
        ];
        for (name, rejected, cause, message) in cases {
            let stores = Stores::new(runtime.clone(), false);
            let open = async |namespace| {
                let db = Db::open(&stores.factory, namespace, 1, Some(Encoder::Natural))
                    .await
                    .unwrap();
                db.enable_feature(Feature::FEATURE_DB_CHECKSUM);
                db
            };
            let mut rejecting = open("rejecting").await;
            let mut dropping = open("dropping").await;
            for db in [&mut rejecting, &mut dropping] {
                write_with(db, &setup, 0, 100, &mut NoOpCallback)
                    .await
                    .unwrap();
            }
            let checksum = rejecting.checksum();

            let err = write_with(&rejecting, &rejected, 1, 101, &mut NoOpCallback)
                .await
                .unwrap_err();
            assert!(
                matches!(&err, DbError::WriteRejected(found) if *found == cause),
                "{name}: {err}"
            );
            assert_eq!(err.to_string(), message, "{name}");
            assert_eq!(rejecting.read_commit_offset().await.unwrap(), 1, "{name}");
            assert_eq!(rejecting.checksum(), checksum, "{name}");

            for db in [&mut rejecting, &mut dropping] {
                write_with(db, &next, 2, 102, &mut NoOpCallback)
                    .await
                    .unwrap();
            }
            assert_eq!(dropping.checksum(), rejecting.checksum(), "{name}");
            assert_eq!(dump(&dropping).await, dump(&rejecting).await, "{name}");
            rejecting.close().await.unwrap();
            dropping.close().await.unwrap();
        }
    })
    .expect("compio starts");
}

/// A failure that the request doesn't cause leaves the request to be retried,
/// with nothing recorded: a failure of the store, or of the callback, or a
/// value that fails to decode without being a notification batch, i.e. a
/// damaged one.
#[test]
fn test_db_failed_write_is_not_rejected() {
    Runtime::block_on_compio(|runtime| async move {
        let failing = FakeCallback {
            on_put: |key| Err(injected_failure(key)),
            ..Default::default()
        };
        // The key of the record that fails, or that the callback fails on
        let cases = [
            ("storage-failure", puts(vec![put("b", "b")]), failing, "b"),
            (
                "put-over-damaged-value",
                puts(vec![put("x", "x")]),
                FakeCallback::default(),
                "x",
            ),
            // Not in the Go test: a deletion reads the record as a put does
            (
                "delete-over-damaged-value",
                WriteRequest {
                    deletes: vec![delete("x")],
                    ..Default::default()
                },
                FakeCallback::default(),
                "x",
            ),
            (
                "delete-range-over-damaged-value",
                WriteRequest {
                    delete_ranges: vec![delete_range("a", "z")],
                    ..Default::default()
                },
                FakeCallback::default(),
                "x",
            ),
        ];
        for (name, request, mut callback, failed_key) in cases {
            let stores = Stores::new(runtime.clone(), false);
            let db = stores.open(Encoder::Natural).await;
            write(&db, &puts(vec![put("a", "a")]), 0).await.unwrap();
            // A value that is not a storage entry, at a regular key, which Go
            // writes too
            put_raw(&db, b"x", &[0x08, 0x01]).await;

            let err = write_with(&db, &request, 1, 0, &mut callback)
                .await
                .unwrap_err();
            assert!(
                matches!(&err, DbError::CorruptedRecord { key, .. }
                    if key == failed_key.as_bytes()),
                "{name}: {err}"
            );
            assert_eq!(db.read_commit_offset().await.unwrap(), 0, "{name}");
            db.close().await.unwrap();
        }
    })
    .expect("compio starts");
}
