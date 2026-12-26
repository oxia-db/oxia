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

/// Each range deletion of a write deletes the keys from its start up to its
/// end, with the operations before it applied.
#[test]
fn test_db_delete_range() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let request = puts(["a", "b", "c", "d", "e"].map(|key| put(key, key)).to_vec());
        write(&mut db, &request, INVALID_OFFSET).await.unwrap();

        let request = WriteRequest {
            delete_ranges: vec![delete_range("b", "c"), delete_range("b", "e")],
            ..Default::default()
        };
        let response = write(&mut db, &request, INVALID_OFFSET).await.unwrap();
        assert_eq!(delete_range_statuses(&response), [Status::OK; 2]);
        assert_eq!(list(&db, &list_range("a", "z")).await, ["a", "e"]);
        db.close().await.unwrap();
    });
}

/// A range deletion that fails while it scans a table leaves the database to
/// close. Go flushes with an update of the term, which is not ported yet: the
/// test flushes the store.
#[test]
fn test_db_delete_range_error_closes_iterator() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        write(&mut db, &puts(vec![put("a", "a"), put("b", "b")]), 0)
            .await
            .unwrap();
        db.reader.inner.kv.flush().await.unwrap();

        // Without an end, the range reaches the internal keys, and the
        // notification batch is not a storage entry
        let request = WriteRequest {
            delete_ranges: vec![delete_range("a", "")],
            ..Default::default()
        };
        let err = write(&mut db, &request, 1).await.unwrap_err();
        let rejection = Rejection::InvalidSystemRecord { key: batch_key(0) };
        assert!(
            matches!(&err, WriteFailure::Rejected(found) if *found == rejection),
            "{err}"
        );
        db.close().await.unwrap();
    });
}

/// A range deletion whose start sorts after its end deletes nothing.
#[test]
fn test_db_delete_range_inverted_range() {
    let cases = [
        ("natural", Encoder::Natural, "c", "a"),
        ("hierarchical", Encoder::Hierarchical, "c", "a"),
        // The empty key sorts first with the hierarchical encoding
        ("hierarchical empty end", Encoder::Hierarchical, "b", ""),
    ];
    for (name, encoder, start, end) in cases {
        simulate(async move |stores| {
            let mut db = stores.open(encoder).await;
            let request = puts(vec![put("a", ""), put("b", ""), put("c", "")]);
            write(&mut db, &request, 0).await.unwrap();

            let request = WriteRequest {
                delete_ranges: vec![delete_range(start, end)],
                ..Default::default()
            };
            let response = write(&mut db, &request, 1).await.unwrap();
            assert_eq!(delete_range_statuses(&response), [Status::OK], "{name}");
            assert_eq!(list_all(&db).await, ["a", "b", "c"], "{name}");
            db.close().await.unwrap();
        });
    }
}

/// A range deletion without an end over more than [`DELETE_RANGE_THRESHOLD`]
/// keys, with the natural encoding, and without notifications: its scan reads
/// the internal keys, which decode, and Go records the range deletion from its
/// start up to the empty key, which deletes nothing. roble refuses a range
/// deletion whose end sorts before its start (`docs/rust/2-architecture.md`
/// §5): the write fails, where Go applies it.
#[test]
fn test_db_delete_range_without_end_past_threshold() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        enable_notifications(&db, false);
        let keys = (0..=DELETE_RANGE_THRESHOLD).map(|i| put(format!("b{i:04}"), "v"));
        write(&mut db, &puts(keys.collect()), 0).await.unwrap();

        let request = WriteRequest {
            delete_ranges: vec![delete_range("b", "")],
            ..Default::default()
        };
        let WriteFailure::Failed(err) = write(&mut db, &request, 1).await.unwrap_err() else {
            panic!("the write is rejected");
        };
        let refused =
            matches!(err, DbError::Store(_)) && err.to_string().contains("is not below its end");
        assert!(refused, "{err}");
        assert!(std::error::Error::source(&err).is_some());
        assert_eq!(commit_offset(&db).await, 0);
        db.close().await.unwrap();
    });
}
