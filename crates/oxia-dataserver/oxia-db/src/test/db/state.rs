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
use crate::notifications::TRIMMED_NOTIFICATIONS_KEY;
use crate::split::filter::SplitFilter;

#[compio::test]
async fn test_new_db_fails_on_invalid_namespace() {
    simulate(async move |stores| {
        let err = Db::open(&stores.factory, "../escape", 1, Some(Encoder::Natural))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("path traversal"), "{err}");
    })
    .await;
}

/// The database refuses to open on an internal record that it can't read
/// back, rather than serve the shard from a wrong state, and the failed open
/// releases the store.
#[compio::test]
async fn test_new_db_fails_on_corrupted_internal_record() {
    let split_filter: &[u8] = b"__oxia/split-filter";
    let deferred_split_filter: &[u8] = b"__oxia/split-deferred-filter";
    let inherited_notifications: &[u8] = b"__oxia/split-notifications";
    let cases: [(&str, &[u8], Vec<u8>, &str); 13] = [
        (
            "last-version-id",
            LAST_VERSION_ID_KEY,
            vec![0xff],
            "doesn't decode",
        ),
        ("checksum", CHECKSUM_KEY, entry_of("abc"), "holds no number"),
        (
            "negative-feature",
            b"__oxia/features/-1",
            entry_of("-1"),
            "invalid feature flag key",
        ),
        (
            "unpadded-feature",
            b"__oxia/features/1",
            entry_of("1"),
            "invalid feature flag key",
        ),
        (
            "feature-beyond-i32",
            b"__oxia/features/2147483648",
            entry_of("2147483648"),
            "invalid feature flag key",
        ),
        (
            "split-filter-entry",
            split_filter,
            vec![0xff],
            "doesn't decode",
        ),
        (
            "split-filter",
            split_filter,
            entry_of("{"),
            "invalid split filter",
        ),
        (
            "deferred-split-filter-entry",
            deferred_split_filter,
            vec![0xff],
            "doesn't decode",
        ),
        (
            "deferred-split-filter",
            deferred_split_filter,
            entry_of("{"),
            "invalid deferred split filter",
        ),
        (
            "inherited-notifications-entry",
            inherited_notifications,
            vec![0xff],
            "doesn't decode",
        ),
        (
            "inherited-notifications",
            inherited_notifications,
            entry_of("{"),
            "invalid inherited notifications",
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
        })
        .await;
    }
}

#[compio::test]
async fn test_db_set_split_filter() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        assert_eq!(db.split_filter, None);

        let filter = SplitFilter {
            min_hash: 100,
            max_hash: 200,
            parent_term: 3,
        };
        db.set_split_filter(filter, 0).await.unwrap();
        assert_eq!(db.split_filter, Some(filter));
        db.close().await.unwrap();

        let db = stores.open(Encoder::Natural).await;
        assert_eq!(db.split_filter, Some(filter));
        db.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_db_reset_checksum_keeps_feature_enabled() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        db.reader.inner.enable_feature(Feature::FEATURE_DB_CHECKSUM);
        write(&mut db, &puts(vec![put("a", "value-a")]), 0)
            .await
            .unwrap();

        db.reset_checksum();
        assert_eq!(db.checksum(), Checksum(0));
        assert!(
            db.reader()
                .features()
                .contains(Feature::FEATURE_DB_CHECKSUM)
        );
        db.close().await.unwrap();
    })
    .await;
}

/// Opening a database releases its store when it fails to read the state of
/// the shard: the next open gets it. Go fails the scan of the feature flags,
/// and the get of the last notification, which the tracker reads: the
/// simulated filesystem fails each of the operations of an open in turn, from
/// a cache that is empty, with the last notification batch in a table that
/// only its get reads. The open of the store ignores a failure to remove the
/// files that it no longer needs: a failure after its operations fails the
/// open.
#[compio::test]
async fn test_new_db_fails_when_read_fails() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        enable_features(&mut db, &[Feature::FEATURE_DB_CHECKSUM], 0)
            .await
            .unwrap();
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
    })
    .await;
}

/// Opening the database reads the feature flags back: when a read fails, it
/// fails rather than serve the shard without the features it couldn't read,
/// which would apply the entries with those features off. Go makes the table
/// of the flags unreadable, and the simulated filesystem fails each of the
/// operations of an open in turn, from a cache that is empty.
#[compio::test]
async fn test_db_feature_flags_read_failure() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        enable_features(&mut db, &[Feature::FEATURE_DB_CHECKSUM], 0)
            .await
            .unwrap();
        db.reader.inner.kv.flush().await.unwrap();
        db.close().await.unwrap();

        for n in 1.. {
            let ops = stores.fs.ops();
            stores.fs.fail_at(n);
            let opened = Db::open(&stores.cold_factory(), NAMESPACE, 1, None).await;
            stores.fs.stop_failing();
            if let Ok(db) = opened {
                assert!(
                    db.reader()
                        .features()
                        .contains(Feature::FEATURE_DB_CHECKSUM),
                    "{n}"
                );
                db.close().await.unwrap();
            }
            if stores.fs.ops() - ops < n {
                break;
            }
        }
    })
    .await;
}

#[compio::test]
async fn test_db_recover_feature_flags_rejects_malformed_keys() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        put_raw(&db, b"__oxia/features/1/extra", &entry_of("1")).await;
        db.close().await.unwrap();

        let err = Db::open(&stores.factory, NAMESPACE, 1, Some(Encoder::Natural))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("invalid feature flag key"),
            "{err}"
        );
    })
    .await;
}

#[compio::test]
async fn test_db_recover_feature_flags_rejects_unsupported_feature() {
    simulate(async move |stores| {
        // A flag for a feature that this binary doesn't support, as an
        // upgraded leader would have written before this binary was rolled
        // back
        let db = stores.open(Encoder::Natural).await;
        let mut key = Vec::new();
        feature_flag_key(999, &mut key);
        put_raw(&db, &key, &entry_of("999")).await;
        db.close().await.unwrap();

        let err = Db::open(&stores.factory, NAMESPACE, 1, Some(Encoder::Natural))
            .await
            .unwrap_err();
        assert!(
            matches!(&err, DbError::UnsupportedFeatures(features)
                if *features == [EnumValue::from(999)]),
            "{err}"
        );

        // A store leaked by the failed open would still hold its lock, and
        // fail the open
        let kv = stores
            .factory
            .new_kv(NAMESPACE, 1, Some(Encoder::Natural))
            .await
            .unwrap();
        kv.close().await.unwrap();
    })
    .await;
}

/// The features that a control request enables are recorded, with its
/// offset: the database opens with them. Each of the features that this
/// binary supports, where Go lists the features of its release before 0.17.
#[compio::test]
async fn test_db_enabled_feature_persistence() {
    for feature in feature::SUPPORTED {
        simulate(async move |stores| {
            let mut db = stores.open(Encoder::Natural).await;
            assert!(!db.reader().features().contains(feature), "{feature:?}");

            enable_features(&mut db, &[feature], 7).await.unwrap();
            assert!(db.reader().features().contains(feature), "{feature:?}");
            db.close().await.unwrap();

            let db = stores.open(Encoder::Natural).await;
            assert!(db.reader().features().contains(feature), "{feature:?}");
            assert_eq!(commit_offset(&db).await, 7, "{feature:?}");
            db.close().await.unwrap();
        })
        .await;
    }
}

#[compio::test]
async fn test_db_checksum_persistence() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        db.reader.inner.enable_feature(Feature::FEATURE_DB_CHECKSUM);
        assert_eq!(db.checksum(), Checksum(0));

        write(&mut db, &puts(vec![put("a", "value-a")]), 0)
            .await
            .unwrap();
        let checksum = db.checksum();
        assert_ne!(checksum, Checksum(0));
        db.close().await.unwrap();

        let db = stores.open(Encoder::Natural).await;
        assert_eq!(db.checksum(), checksum);
        db.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_db_checksum_updates_on_write() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        db.reader.inner.enable_feature(Feature::FEATURE_DB_CHECKSUM);
        let mut checksums = vec![db.checksum()];
        for i in 0..5 {
            let request = puts(vec![put(format!("key-{i}"), format!("value-{i}"))]);
            write(&mut db, &request, i).await.unwrap();
            checksums.push(db.checksum());
        }

        // All the checksums differ
        for (i, checksum) in checksums.iter().enumerate() {
            assert!(!checksums[i + 1..].contains(checksum), "{i}: {checksums:?}");
        }
        db.close().await.unwrap();
    })
    .await;
}

/// Two databases of the shard, each in stores of its own, that apply the same
/// writes have the same checksum.
#[compio::test]
async fn test_db_checksum_deterministic() {
    let request = puts(vec![put("a", "1"), put("b", "2"), put("c", "3")]);
    let mut checksums = Vec::new();
    for _ in 0..2 {
        let stores = Stores::new(false);
        let mut db = stores.open(Encoder::Natural).await;
        db.reader.inner.enable_feature(Feature::FEATURE_DB_CHECKSUM);
        write(&mut db, &request, 0).await.unwrap();
        checksums.push(db.checksum());
        db.close().await.unwrap();
    }
    assert_eq!(checksums[0], checksums[1]);
}

#[compio::test]
async fn test_db_delete() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        write(&mut db, &puts(vec![put("a", "a")]), 13)
            .await
            .unwrap();
        db.delete().await.unwrap();

        let db = stores.open(Encoder::Natural).await;
        assert_eq!(status_of(&db, "a").await, Status::KEY_NOT_FOUND);
        db.close().await.unwrap();
    })
    .await;
}

/// Not in the Go tests: the statistics count the reads as Go's do, a record
/// that an iterator of a prefix reads as a get, and the operations of the
/// writes applied.
#[compio::test]
async fn test_db_stats() {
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
        let mut it = db.reader.key_prefix_iterator(b"p/", b"").unwrap();
        it.seek_ge(b"p/").await.unwrap();
        it.record(b"a", b"", false, &mut GetResponse::default())
            .await
            .unwrap();
        drop(it);
        db.reader.list_prefix(b"p/", b"").unwrap();

        let stats = db.reader().stats().await;
        assert!(stats.db_size_bytes > 0);
        assert_eq!(stats.read_ops_total, 5);
        assert_eq!(stats.write_ops_total, 4);
        assert!(!stats.split_filter_pending);
        db.close().await.unwrap();
    })
    .await;
}

/// The statistics don't fail, as Go's: a size that the walk of the files
/// can't read is 0.
#[compio::test]
async fn test_db_stats_without_the_size_of_the_files() {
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
    })
    .await;
}

/// The commit offset is the offset of the last write applied, or none before
/// the first.
#[compio::test]
async fn test_db_read_commit_offset() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        assert_eq!(commit_offset(&db).await, INVALID_OFFSET);
        write(&mut db, &puts(vec![put("a", "a")]), 13)
            .await
            .unwrap();
        assert_eq!(commit_offset(&db).await, 13);
        db.close().await.unwrap();
    })
    .await;
}

/// An open that fails waits for the merge that its store has started: the next one finds the store
/// free. It is on disk, as the simulated one never waits, so nothing would run beside the open.
#[compio::test]
async fn test_new_db_failure_waits_for_the_tasks_of_its_store() {
    on_disk("failed-open-merges", async |factory, _| {
        let encoder = Some(Encoder::Natural);
        let db = Db::open(&factory, NAMESPACE, 1, encoder).await.unwrap();
        put_raw(&db, TRIMMED_NOTIFICATIONS_KEY, &entry_of("abc")).await;
        db.close().await.unwrap();
        // Two tables that overlap, which the next open merges
        let options = Options::new()
            .wal(Wal::Off)
            .disable_automatic_compactions(true);
        let dir = factory.dir(NAMESPACE, 1);
        let store = roble::open_with(&factory.env, &dir, options).await;
        let store = store.unwrap();
        for _ in 0..2 {
            let mut batch = store.indexed_batch();
            for i in 0..5000 {
                batch.put(format!("key-{i}").as_bytes(), b"").unwrap();
            }
            batch.commit().await.unwrap();
            store.flush().await.unwrap();
        }
        store.close().await.unwrap();

        let error = Db::open(&factory, NAMESPACE, 1, None).await.unwrap_err();

        assert!(matches!(error, DbError::InvalidNumber { .. }), "{error}");
        let kv = factory.new_kv(NAMESPACE, 1, None).await.unwrap();
        kv.close().await.unwrap();
    })
    .await;
}
