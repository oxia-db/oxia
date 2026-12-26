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

/// A write request that can't be applied is rejected: it has no effect, and
/// only its offset is recorded, so that its log entry counts as applied. The
/// database stays the same as on a replica that dropped the request without
/// recording it, as a leader that answered the client with the error does. Its
/// log says so.
#[test]
fn test_db_rejected_write() {
    let logs = CapturedLogs::new(tracing::Level::WARN);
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
                let db = open(&stores.factory, namespace, 1, Some(Encoder::Natural)).await;
                db.reader.inner.enable_feature(Feature::FEATURE_DB_CHECKSUM);
                db
            };
            let mut rejecting = open("rejecting").await;
            let mut dropping = open("dropping").await;
            for db in [&mut rejecting, &mut dropping] {
                write_at(db, &setup, 0, 100).await.unwrap();
            }
            let checksum = rejecting.checksum();

            let err = write_at(&mut rejecting, &rejected, 1, 101)
                .await
                .unwrap_err();
            assert!(
                matches!(&err, WriteFailure::Rejected(found) if *found == cause),
                "{name}: {err}"
            );
            assert_eq!(err.to_string(), message, "{name}");
            assert_eq!(commit_offset(&rejecting).await, 1, "{name}");
            assert_eq!(rejecting.checksum(), checksum, "{name}");

            for db in [&mut rejecting, &mut dropping] {
                write_at(db, &next, 2, 102).await.unwrap();
            }
            assert_eq!(dropping.checksum(), rejecting.checksum(), "{name}");
            assert_eq!(dump(&dropping).await, dump(&rejecting).await, "{name}");
            rejecting.close().await.unwrap();
            dropping.close().await.unwrap();
        }
    })
    .expect("compio starts");
    let logs = logs.lines("Rejected write request, it has no effect");
    assert_eq!(logs.len(), 3);
    assert!(
        logs[0].contains("shard=1 offset=1 error=write rejected: invalid sequential key: "),
        "{logs:?}"
    );
}

/// A failure that the request doesn't cause leaves the request to be retried,
/// with nothing recorded: a value that fails to decode without being a
/// notification batch, i.e. a damaged one.
#[test]
fn test_db_failed_write_is_not_rejected() {
    Runtime::block_on_compio(|runtime| async move {
        // The key of the record that fails
        let cases = [
            (
                "put-over-damaged-value",
                puts(vec![put("x", "x")]),
                b"x".to_vec(),
            ),
            // Not in the Go test: a deletion reads the record as a put does
            (
                "delete-over-damaged-value",
                WriteRequest {
                    deletes: vec![delete("x")],
                    ..Default::default()
                },
                b"x".to_vec(),
            ),
            (
                "delete-range-over-damaged-value",
                WriteRequest {
                    delete_ranges: vec![delete_range("a", "z")],
                    ..Default::default()
                },
                b"x".to_vec(),
            ),
        ];
        for (name, request, failed_key) in cases {
            let stores = Stores::new(runtime.clone(), false);
            let mut db = stores.open(Encoder::Natural).await;
            write(&mut db, &puts(vec![put("a", "a")]), 0).await.unwrap();
            // A value that is not a storage entry, at a regular key, which Go
            // writes too
            put_raw(&db, b"x", &[0x08, 0x01]).await;

            let err = write(&mut db, &request, 1).await.unwrap_err();
            assert!(
                matches!(&err, WriteFailure::Failed(DbError::CorruptedRecord { key, .. })
                    if *key == failed_key),
                "{name}: {err}"
            );
            assert_eq!(commit_offset(&db).await, 0, "{name}");
            db.close().await.unwrap();
        }
    })
    .expect("compio starts");
}
