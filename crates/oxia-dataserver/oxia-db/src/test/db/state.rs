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

#[test]
fn test_new_db_fails_on_invalid_namespace() {
    simulate(async move |stores| {
        let err = Db::open(&stores.factory, "../escape", 1, Some(Encoder::Natural))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("path traversal"), "{err}");
    });
}

/// The database refuses to open on an internal record that it can't read
/// back, rather than serve the shard from a wrong state, and the failed open
/// releases the store.
#[test]
fn test_new_db_fails_on_corrupted_internal_record() {
    let cases: [(&str, &[u8], Vec<u8>, &str); 4] = [
        (
            "commit-offset",
            COMMIT_OFFSET_KEY,
            entry_of("abc"),
            "holds no number",
        ),
        (
            "last-version-id",
            LAST_VERSION_ID_KEY,
            vec![0xff],
            "doesn't decode",
        ),
        (
            "notification-key",
            b"__oxia/notifications/!",
            entry_of(""),
            "invalid notification batch key",
        ),
        (
            "trimmed-notifications",
            notifications::TRIMMED_NOTIFICATIONS_KEY,
            entry_of("abc"),
            "holds no number",
        ),
    ];
    for (name, key, value, message) in cases {
        simulate(async move |stores| {
            let db = stores.open(Encoder::Natural).await;
            put_raw(&db, key, &value).await;
            db.close().await.unwrap();

            let err = Db::open(&stores.factory, NAMESPACE, 1, Some(Encoder::Natural))
                .await
                .unwrap_err();
            assert!(err.to_string().contains(message), "{name}: {err}");

            // The failed open released the store
            let kv = stores
                .factory
                .new_kv(NAMESPACE, 1, Some(Encoder::Natural))
                .await
                .unwrap();
            kv.close().await.unwrap();
        });
    }
}

/// Opening a database releases its store when it fails to read the state of the
/// shard: the next open gets it. Go fails the get of the last notification,
/// which the tracker reads: the simulated filesystem fails each of the
/// operations of an open in turn, from a cache that is empty, with the last
/// notification batch in a table that only its get reads. The open of the store
/// ignores a failure to remove the files that it no longer needs: a failure
/// after its operations fails the open.
#[test]
fn test_new_db_fails_when_read_fails() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        write(&mut db, &puts(vec![put("a", "a")]), 1).await.unwrap();
        db.reader.inner.kv.flush().await.unwrap();
        put_raw(&db, &batch_key(2), b"").await;
        db.close().await.unwrap();

        let ops = stores.fs.ops();
        let factory = stores.cold_factory();
        let kv = factory.new_kv(NAMESPACE, 1, None).await.unwrap();
        let store_ops = stores.fs.ops() - ops;
        kv.close().await.unwrap();

        let mut failures = 0;
        for n in 1.. {
            let ops = stores.fs.ops();
            stores.fs.fail_at(n);
            let opened = Db::open(&stores.cold_factory(), NAMESPACE, 1, None).await;
            stores.fs.stop_failing();
            let failed = stores.fs.ops() - ops >= n;
            match opened {
                Ok(db) => {
                    assert!(!failed || n <= store_ops, "{n}: the failure is ignored");
                    db.close().await.unwrap();
                }
                Err(err) => {
                    assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
                    failures += 1;
                }
            }
            // The next open gets the store, and removes the files that a
            // failure left
            let db = Db::open(&stores.cold_factory(), NAMESPACE, 1, None).await;
            db.unwrap().close().await.unwrap();
            if !failed {
                break;
            }
        }
        assert!(failures > 0);
    });
}

#[test]
fn test_db_delete() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        write(&mut db, &puts(vec![put("a", "a")]), 13)
            .await
            .unwrap();
        db.delete().await.unwrap();

        let db = stores.open(Encoder::Natural).await;
        assert_eq!(status_of(&db, "a").await, Status::KEY_NOT_FOUND);
        db.close().await.unwrap();
    });
}

/// Not in the Go tests: the statistics count the reads as Go's do, and the
/// operations of the writes applied.
#[test]
fn test_db_stats() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let request = WriteRequest {
            puts: vec![put("a", "0"), put("p/1", "1")],
            deletes: vec![delete("b")],
            delete_ranges: vec![delete_range("x", "y")],
            ..Default::default()
        };
        write(&mut db, &request, 0).await.unwrap();

        get(&db, &get_value("a")).await.unwrap();
        list(&db, &ListRequest::default()).await;
        range_scan(&db, &RangeScanRequest::default()).await;

        let stats = db.reader().stats().await;
        assert!(stats.db_size_bytes > 0);
        assert_eq!(stats.read_ops_total, 3);
        assert_eq!(stats.write_ops_total, 4);
        db.close().await.unwrap();
    });
}

/// The statistics don't fail, as Go's: a size that the walk of the files
/// can't read is 0.
#[test]
fn test_db_stats_without_the_size_of_the_files() {
    on_disk("db-stats", async |factory, fs| {
        let mut db = open(&factory, NAMESPACE, 1, Some(Encoder::Natural)).await;
        let request = WriteRequest {
            puts: vec![put("a", "0")],
            ..Default::default()
        };
        write(&mut db, &request, 0).await.unwrap();
        fs.fail_when(|op, _| op == Op::DiskUsage);
        let stats = db.reader().stats().await;
        assert_eq!(stats.db_size_bytes, 0);
        assert_eq!(stats.write_ops_total, 1);
        fs.heal();
        db.close().await.unwrap();
    });
}

/// The commit offset is the offset of the last write applied, or none before
/// the first.
#[test]
fn test_db_read_commit_offset() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        assert_eq!(commit_offset(&db).await, INVALID_OFFSET);
        write(&mut db, &puts(vec![put("a", "a")]), 13)
            .await
            .unwrap();
        assert_eq!(commit_offset(&db).await, 13);
        db.close().await.unwrap();
    });
}
