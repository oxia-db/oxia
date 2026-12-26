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

/// A write whose commit fails leaves the database as it was: its commit
/// offset, its checksum and the version id of the next put, which the write
/// takes when it is applied again. Go fails each of the puts into the batch
/// too, which fail only past 4 GiB in roble. The simulated filesystem fails
/// each of the operations of the commit in turn, in the log of a store that
/// keeps one.
#[test]
fn test_db_process_write_fails_when_write_fails() {
    Runtime::block_on_compio(|runtime| async move {
        let request = puts(vec![put("a", "v")]);
        let checksum = Feature::FEATURE_DB_CHECKSUM;
        // The checksum once the write is applied, with nothing failing
        let stores = Stores::new(runtime.clone(), false);
        let mut db = stores.open(Encoder::Natural).await;
        enable_features(&mut db, &[checksum], 0).await.unwrap();
        write(&mut db, &request, 1).await.unwrap();
        let applied = db.checksum();
        db.close().await.unwrap();

        let mut failures = 0;
        for n in 1.. {
            let stores = Stores::new(runtime.clone(), true);
            let mut db = stores.open(Encoder::Natural).await;
            enable_features(&mut db, &[checksum], 0).await.unwrap();
            let before = db.checksum();
            let ops = stores.fs.ops();
            stores.fs.fail_at(n);
            let written = write(&mut db, &request, 1).await;
            stores.fs.stop_failing();
            let failed = stores.fs.ops() - ops >= n;
            let errored = written.is_err();
            if let Err(err) = written {
                assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
                assert_eq!(db.checksum(), before, "{n}");
                assert_eq!(commit_offset(&db).await, 0, "{n}");
                assert!(!key_exists(&db, b"a").await, "{n}");
                let response = write(&mut db, &request, 1).await.unwrap();
                assert_eq!(put_results(&response), [(Status::OK, Some((0, 0)))], "{n}");
            }
            assert_eq!(db.checksum(), applied, "{n}");
            assert_eq!(commit_offset(&db).await, 1, "{n}");
            db.close().await.unwrap();
            failures += usize::from(errored);
            if !failed {
                break;
            }
        }
        assert!(failures > 0);
    })
    .expect("compio starts");
}

/// A range deletion that fails to read its range fails the write, which
/// deletes nothing. Go fails the scan, the read of a value and the release of
/// the scan, and the deletion of a key in the batch, which fails only past
/// 4 GiB in roble. The simulated filesystem fails each of the operations of the
/// write in turn, from a cache that is empty.
#[test]
fn test_db_process_write_delete_range_fails_when_storage_fails() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        for key in [b"a", b"b"] {
            put_raw(&db, key, &entry_of("")).await;
        }
        db.reader.inner.kv.flush().await.unwrap();
        flush_notification_batch(&mut db).await;
        db.close().await.unwrap();

        let request = WriteRequest {
            delete_ranges: vec![delete_range("a", "c")],
            ..Default::default()
        };
        let mut failures = 0;
        for n in 1.. {
            let mut db = open(&stores.cold_factory(), NAMESPACE, 1, None).await;
            let ops = stores.fs.ops();
            stores.fs.fail_at(n);
            let written = write(&mut db, &request, 0).await;
            stores.fs.stop_failing();
            let failed = stores.fs.ops() - ops >= n;
            match written {
                Ok(_) => {
                    assert!(!failed, "{n}: the failure is ignored");
                    assert!(!key_exists(&db, b"a").await && !key_exists(&db, b"b").await);
                }
                Err(err) => {
                    assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
                    assert!(
                        key_exists(&db, b"a").await && key_exists(&db, b"b").await,
                        "{n}"
                    );
                    failures += 1;
                }
            }
            db.close().await.unwrap();
            if !failed {
                break;
            }
        }
        assert!(failures > 0);
    });
}

/// A put over a record keeps the fields of its entry that this version
/// doesn't know, which a newer version wrote, as Go does. Not in the Go tests.
#[test]
fn test_db_put_keeps_unknown_fields() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        // Field 99, a varint
        let unknown = [0x98, 0x06, 0x01];
        let mut entry = entry_of("v0");
        entry.extend_from_slice(&unknown);
        put_raw(&db, b"a", &entry).await;

        write(&mut db, &puts(vec![put("a", "v1")]), 0)
            .await
            .unwrap();
        let stored = stored_value(&db, b"a").await.unwrap();
        assert!(stored.ends_with(&unknown), "{}", stored.escape_ascii());
        assert_eq!(
            StorageEntry::decode_from_slice(&stored).unwrap().value,
            b"v1"
        );
        db.close().await.unwrap();
    });
}

/// A response that is used again says what the write did, as a new one does:
/// the caller keeps one for its writes (D39). Not in the Go tests.
#[test]
fn test_db_process_write_reuses_response() {
    let identity = PutRequest {
        client_identity: Some(b"client".to_vec()),
        session_id: Some(5),
        ..put("a", "v")
    };
    let requests = [
        WriteRequest {
            puts: vec![identity],
            deletes: vec![delete("x")],
            delete_ranges: vec![delete_range("m", "n")],
            ..Default::default()
        },
        // A put that fails where a put had a version, and a put without the
        // client identity of the one before
        puts(vec![
            PutRequest {
                expected_version_id: Some(99),
                ..put("a", "v")
            },
            put("b", "v"),
        ]),
        // Fewer operations
        puts(vec![put("c", "v")]),
    ];
    simulate(async move |stores| {
        let open =
            async |namespace| open(&stores.factory, namespace, 1, Some(Encoder::Natural)).await;
        let (mut fresh, mut reused) = (open("fresh").await, open("reused").await);
        let mut response = WriteResponse::default();
        for (offset, request) in (0..).zip(&requests) {
            let expected = write(&mut fresh, request, offset).await.unwrap();
            let bytes = request.encode_to_vec();
            let view = WriteRequestView::decode_view(&bytes).unwrap();
            process_write(&mut reused, view, offset, 0, &mut response)
                .await
                .unwrap();
            assert_eq!(response, expected, "{offset}");
        }
        fresh.close().await.unwrap();
        reused.close().await.unwrap();
    });
}

/// A write that fails says nothing in its response, as Go returns none: not
/// what its operations before the failure did, which isn't committed, nor
/// what an earlier write said in the same response (D39). Not in the Go
/// tests.
#[test]
fn test_db_process_write_failure_clears_response() {
    Runtime::block_on_compio(|runtime| async move {
        let earlier = puts(vec![put("a", "v"), put("b", "v")]);
        // The put of a record that doesn't decode fails the request
        let request = puts(vec![put("c", "v"), put("x", "v")]);
        let stores = Stores::new(runtime.clone(), false);
        let mut db = stores.open(Encoder::Natural).await;
        put_raw(&db, b"x", &[0x08, 0x01]).await;
        let mut response = WriteResponse::default();
        for (offset, request) in [(0, &earlier), (1, &request)] {
            let bytes = request.encode_to_vec();
            let view = WriteRequestView::decode_view(&bytes).unwrap();
            let written = process_write(&mut db, view, offset, 0, &mut response).await;
            assert_eq!(written.is_ok(), offset == 0, "{offset}");
        }
        assert_eq!(response, WriteResponse::default());
        assert!(!key_exists(&db, b"c").await);
        assert_eq!(commit_offset(&db).await, 0);
        db.close().await.unwrap();
    })
    .expect("compio starts");
}

/// A write logs each operation that it applies, at the debug level, with Go's
/// messages: a put with the version it gives the record, a deletion, and a
/// range deletion.
#[test]
fn test_db_process_write_logs_operations_at_debug_level() {
    // tracing caches, for each log, whether a subscriber wants it. While only
    // one subscriber is registered, a log that first runs on the thread of
    // another test asks that thread's, which wants none: the log would stay
    // off here too. With a second one, each log asks the subscriber of its
    // thread, each time it runs.
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .without_time()
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .finish();
    let request = WriteRequest {
        puts: vec![
            PutRequest {
                session_id: Some(5),
                client_identity: Some(b"client".to_vec()),
                ..put("a", "v")
            },
            put("b", "v"),
        ],
        deletes: vec![delete("a")],
        delete_ranges: vec![delete_range("b", "c")],
        ..Default::default()
    };
    tracing::subscriber::with_default(subscriber, || {
        simulate(async move |stores| {
            let mut db = stores.open(Encoder::Natural).await;
            write(&mut db, &request, 0).await.unwrap();
            db.close().await.unwrap();
        });
    });
    let text = logs.text();
    let lines: Vec<&str> = text
        .lines()
        .filter(|line| line.contains(" oxia_db: "))
        .collect();
    assert_eq!(
        lines,
        [
            "DEBUG oxia_db: Applied put operation key=a version_id=0 \
             modifications_count=0 created_timestamp=0 modified_timestamp=0 session_id=5 \
             client_identity=client",
            "DEBUG oxia_db: Applied put operation key=b version_id=1 \
             modifications_count=0 created_timestamp=0 modified_timestamp=0",
            "DEBUG oxia_db: Applied delete operation key=a",
            "DEBUG oxia_db: Applied delete range operation key_start=b key_end=c",
        ],
        "{text}"
    );
}
