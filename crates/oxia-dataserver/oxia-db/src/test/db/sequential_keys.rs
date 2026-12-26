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

/// A sequential put generates its key: its prefix, the put's key, then each
/// value of the last key of the sequence plus the put's delta for it. A put
/// without a partition key, or whose first delta is zero, or with fewer deltas
/// than the values of the sequence, rejects the write, and one that expects a
/// version fails. A plain key below the sequence that only starts with the
/// prefix, e.g. "b+xxxx", has no value.
#[test]
fn test_db_sequential_keys() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let invalid = |reason| Err(Rejection::InvalidSequentialKey(reason));
        let no_partition = PutRequest {
            partition_key: None,
            ..sequential("a", &[3])
        };
        let key = sequential_key(&mut db, no_partition, 0).await;
        assert_eq!(key, invalid("missing partition key"));
        let key = sequential_key(&mut db, sequential("a", &[0]), 0).await;
        assert_eq!(key, invalid("the first delta must be above zero"));

        let request = puts(vec![PutRequest {
            expected_version_id: Some(1),
            ..sequential("a", &[5])
        }]);
        let response = write(&mut db, &request, 0).await.unwrap();
        assert_eq!(
            put_results(&response),
            [(Status::UNEXPECTED_VERSION_ID, None)]
        );

        let cases: [(&[u64], &[u64]); 3] = [(&[5], &[5]), (&[3], &[8]), (&[6, 9], &[14, 9])];
        for (deltas, values) in cases {
            let key = sequential_key(&mut db, sequential("a", deltas), 0).await;
            assert_eq!(key, Ok(seq_key("a", values)), "{deltas:?}");
        }
        let key = sequential_key(&mut db, sequential("a", &[2]), 0).await;
        assert_eq!(key, invalid("missing sequence deltas"));

        for (prefix, plain) in [("b", "b+xxxx"), ("c", "c+.....")] {
            let plain = PutRequest {
                partition_key: Some(b"x".to_vec()),
                ..put(plain, "0")
            };
            write(&mut db, &puts(vec![plain]), 0).await.unwrap();
            let key = sequential_key(&mut db, sequential(prefix, &[2]), 0).await;
            assert_eq!(key, Ok(seq_key(prefix, &[2])));
        }

        let key = sequential_key(&mut db, sequential("a", &[6, 9, 15]), 0).await;
        assert_eq!(key, Ok(seq_key("a", &[20, 18, 15])));
        db.close().await.unwrap();
    });
}

/// A sequential key is the last key of the sequence plus the delta. When
/// reading the last key fails, the put fails: taking the sequence for empty
/// would restart it, and overwrite its first keys. Go makes the table of the
/// sequence unreadable; the simulated filesystem fails each of the operations
/// of the write in turn, from a cache that is empty.
#[test]
fn test_db_sequential_keys_read_failure() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        // The keys of the sequence, in a table of their own
        for value in [1, 2] {
            put_raw(&db, seq_key("a", &[value]).as_bytes(), &entry_of("x")).await;
        }
        db.reader.inner.kv.flush().await.unwrap();
        flush_notification_batch(&mut db).await;
        db.close().await.unwrap();

        let request = puts(vec![sequential("a", &[1])]);
        let (mut next, mut failures) = (3, 0);
        for n in 1.. {
            let mut db = open(&stores.cold_factory(), NAMESPACE, 1, None).await;
            let ops = stores.fs.ops();
            stores.fs.fail_at(n);
            let written = write(&mut db, &request, 0).await;
            stores.fs.stop_failing();
            let failed = stores.fs.ops() - ops >= n;
            match written {
                Ok(response) => {
                    let key = text(response.puts[0].key.as_deref().unwrap());
                    assert_eq!(key, seq_key("a", &[next]), "{n}");
                    next += 1;
                }
                Err(err) => {
                    assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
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

/// A delta that takes a value of the sequence to the max, or past it, rejects
/// the write: past the max, the value would wrap, and the key would sort below
/// the last one; at the max, the next put wouldn't find the key, since the
/// last key is looked up below the max. The rejected puts leave the sequence
/// as it was.
#[test]
fn test_db_sequential_keys_overflow() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let overflows = Err(Rejection::InvalidSequentialKey("the sequence overflows"));
        let max = u64::MAX;
        let mut key = async |prefix: &str, deltas: &[u64]| {
            sequential_key(&mut db, sequential(prefix, deltas), 0).await
        };
        assert_eq!(key("a", &[max]).await, overflows);

        assert_eq!(key("b", &[5]).await, Ok(seq_key("b", &[5])));
        assert_eq!(key("b", &[max]).await, overflows);
        assert_eq!(key("b", &[max - 5]).await, overflows);
        assert_eq!(key("b", &[3]).await, Ok(seq_key("b", &[8])));

        // At a value after the first too
        assert_eq!(key("c", &[2, 4]).await, Ok(seq_key("c", &[2, 4])));
        assert_eq!(key("c", &[1, max]).await, overflows);
        assert_eq!(key("c", &[1, max - 4]).await, overflows);
        db.close().await.unwrap();
    });
}

/// A plain key made of the prefix of an empty sequence, then a byte that sorts
/// before "-", is the last key below the sequence. Without
/// `FEATURE_SEQUENCE_LAST_KEY_SEPARATOR`, the puts continue the sequence from
/// it, like the versions that take it as the last key, so that the replicas
/// generate the same keys: "users" can't continue from "users+eu-west", and
/// its write is rejected. With it, the sequences start from zero.
#[test]
fn test_db_sequence_tail_shared_prefix() {
    let cases: [(bool, [&str; 3]); 2] = [
        (
            false,
            [
                "orders-00000000000000002026",
                "orders-00000000000000002027",
                "",
            ],
        ),
        (
            true,
            [
                "orders-00000000000000000001",
                "orders-00000000000000000002",
                "users-00000000000000000001",
            ],
        ),
    ];
    for encoder in [Encoder::Natural, Encoder::Hierarchical] {
        for (enabled, expected) in cases {
            simulate(async move |stores| {
                let mut db = stores.open(encoder).await;
                if enabled {
                    db.reader
                        .inner
                        .enable_feature(Feature::FEATURE_SEQUENCE_LAST_KEY_SEPARATOR);
                }
                let plain = puts(vec![
                    put("orders+archive-2025", ""),
                    put("users+eu-west", ""),
                ]);
                write(&mut db, &plain, 0).await.unwrap();
                let mut keys = Vec::new();
                for prefix in ["orders", "orders", "users"] {
                    let key = sequential_key(&mut db, sequential(prefix, &[1]), 0).await;
                    keys.push(key_or_empty(key));
                }
                assert_eq!(keys, expected, "{encoder:?}, enabled: {enabled}");
                db.close().await.unwrap();
            });
        }
    }
}

/// The last key below the sequence, "seq-05", has the prefix and the dash of
/// the sequence, but a value of 2 digits. Without
/// `FEATURE_SEQUENCE_LAST_KEY_SEPARATOR`, the puts read its value, as Go's
/// `Sscanf` reads it, and generate the same key: the second overwrites the
/// first. With it, their writes are rejected.
#[test]
fn test_db_sequential_keys_tail_not_of_the_sequence() {
    let cases: [(bool, [&str; 2]); 2] = [(false, ["seq-00000000000000000006"; 2]), (true, [""; 2])];
    for encoder in [Encoder::Natural, Encoder::Hierarchical] {
        for (enabled, expected) in cases {
            simulate(async move |stores| {
                let mut db = stores.open(encoder).await;
                if enabled {
                    db.reader
                        .inner
                        .enable_feature(Feature::FEATURE_SEQUENCE_LAST_KEY_SEPARATOR);
                }
                write(&mut db, &puts(vec![put("seq-05", "")]), 0)
                    .await
                    .unwrap();
                let mut keys = Vec::new();
                for offset in 1..=2 {
                    let key = sequential_key(&mut db, sequential("seq", &[1]), offset).await;
                    keys.push(key_or_empty(key));
                }
                assert_eq!(keys, expected, "{encoder:?}, enabled: {enabled}");
                db.close().await.unwrap();
            });
        }
    }
}

/// A sequential put that can't generate its key rejects the whole write, and
/// with `FEATURE_SEQUENCE_KEY_VALIDATION` it fails alone, with
/// INVALID_ARGUMENT and no key, while the rest of the write applies. Either
/// way, the waiters of the sequence get no key.
#[test]
fn test_db_sequence_key_validation() {
    Runtime::block_on_compio(|runtime| async move {
        let no_partition = PutRequest {
            partition_key: None,
            ..sequential("a", &[1])
        };
        let cases = [
            (
                "missing partition key",
                no_partition,
                "missing partition key",
            ),
            (
                "first delta is zero",
                sequential("a", &[0]),
                "the first delta must be above zero",
            ),
            (
                "overflow",
                sequential("max", &[2]),
                "the sequence overflows",
            ),
            (
                "not a sequence key",
                sequential("plain", &[1]),
                "a key is not part of the sequence",
            ),
        ];
        for (name, sequential_put, reason) in cases {
            let stores = Stores::new(runtime.clone(), false);
            let mut db = stores.open(Encoder::Natural).await;
            // A sequence close to the max, and a key with the prefix of a
            // sequence that is not part of it
            let setup = puts(vec![sequential("max", &[u64::MAX - 1]), put("plain-", "")]);
            write(&mut db, &setup, 0).await.unwrap();
            let mut keys = list_all(&db).await;
            let mut waiter = db
                .reader()
                .sequence_updates(&sequential_put.key)
                .await
                .unwrap();
            // Drop the last key of the sequence
            let _ = receive_now(&mut waiter);

            let request = puts(vec![sequential_put, put("valid", "0")]);
            let err = write(&mut db, &request, 1).await.unwrap_err();
            let rejection = Rejection::InvalidSequentialKey(reason);
            assert!(
                matches!(&err, WriteFailure::Rejected(found) if *found == rejection),
                "{name}: {err}"
            );
            assert_eq!(list_all(&db).await, keys, "{name}");

            db.reader
                .inner
                .enable_feature(Feature::FEATURE_SEQUENCE_KEY_VALIDATION);
            let response = write(&mut db, &request, 2).await.unwrap();
            let statuses = put_statuses(&response);
            assert_eq!(statuses, [Status::INVALID_ARGUMENT, Status::OK], "{name}");
            assert_eq!(response.puts[0].key, None, "{name}");
            assert_eq!(commit_offset(&db).await, 2, "{name}");
            keys.push("valid".into());
            assert_eq!(list_all(&db).await, keys, "{name}");
            assert_eq!(receive_now(&mut waiter), Poll::Pending, "{name}");
            db.close().await.unwrap();
        }
    })
    .expect("compio starts");
}

/// With `FEATURE_SEQUENCE_KEY_VALIDATION`, a value of the sequence without a
/// delta in the put keeps its value. Without it, the write is rejected.
#[test]
fn test_db_sequence_key_missing_deltas() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let key = sequential_key(&mut db, sequential("a", &[1, 2, 3]), 0).await;
        assert_eq!(key, Ok(seq_key("a", &[1, 2, 3])));
        let key = sequential_key(&mut db, sequential("a", &[1]), 1).await;
        assert_eq!(
            key,
            Err(Rejection::InvalidSequentialKey("missing sequence deltas"))
        );

        db.reader
            .inner
            .enable_feature(Feature::FEATURE_SEQUENCE_KEY_VALIDATION);
        let key = sequential_key(&mut db, sequential("a", &[1]), 2).await;
        assert_eq!(key, Ok(seq_key("a", &[2, 2, 3])));
        let key = sequential_key(&mut db, sequential("a", &[5, 1]), 3).await;
        assert_eq!(key, Ok(seq_key("a", &[7, 3, 3])));
        db.close().await.unwrap();
    });
}

/// A waiter of a sequence gets the key of each write that commits one: of a
/// write with several, the last, since each sequential put continues from the
/// one before it, in the batch. A new waiter gets the last key of the
/// sequence.
#[test]
fn test_db_sequential_keys_notification() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let mut waiter = db.reader().sequence_updates(b"a").await.unwrap();
        assert_eq!(receive_now(&mut waiter), Poll::Pending);

        let key = sequential_key(&mut db, sequential("a", &[3]), 0).await;
        assert_eq!(key, Ok(seq_key("a", &[3])));
        assert_eq!(receive_now(&mut waiter), received(seq_key("a", &[3])));

        let request = puts(vec![sequential("a", &[5]), sequential("a", &[10])]);
        let response = write(&mut db, &request, 0).await.unwrap();
        let keys: Vec<_> = response
            .puts
            .iter()
            .map(|put| text(put.key.as_deref().unwrap()))
            .collect();
        assert_eq!(keys, [seq_key("a", &[8]), seq_key("a", &[18])]);
        assert_eq!(receive_now(&mut waiter), received(seq_key("a", &[18])));
        assert_eq!(receive_now(&mut waiter), Poll::Pending);
        drop(waiter);

        let mut waiter = db.reader().sequence_updates(b"a").await.unwrap();
        assert_eq!(receive_now(&mut waiter), received(seq_key("a", &[18])));
        db.close().await.unwrap();
        // Closing the database ends its waiters
        assert_eq!(receive_now(&mut waiter), Poll::Ready(None));
    });
}

/// The waiters of a sequence only get the keys that its sequential puts
/// commit: neither a rejected sequential put nor a write rejected after its
/// sequential put gives them a key, nor does the next write, which commits a
/// put of the key of the sequence that is not sequential.
#[test]
fn test_db_sequential_keys_notification_rejected_write() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let mut waiter = db.reader().sequence_updates(b"a").await.unwrap();
        let key = sequential_key(&mut db, sequential("a", &[1, 1]), 0).await;
        assert_eq!(key, Ok(seq_key("a", &[1, 1])));
        assert_eq!(receive_now(&mut waiter), received(seq_key("a", &[1, 1])));

        let no_partition = PutRequest {
            partition_key: None,
            ..sequential("b", &[1])
        };
        let requests = [
            // Fewer deltas than the values of the sequence
            puts(vec![sequential("a", &[1])]),
            puts(vec![sequential("a", &[1, 1]), no_partition]),
        ];
        for (offset, request) in (1..).zip(&requests) {
            let err = write(&mut db, request, offset).await.unwrap_err();
            assert!(matches!(err, WriteFailure::Rejected(_)), "{offset}: {err}");
            assert_eq!(list_all(&db).await, [seq_key("a", &[1, 1])], "{offset}");
            assert_eq!(receive_now(&mut waiter), Poll::Pending, "{offset}");
        }
        write(&mut db, &puts(vec![put("a", "")]), 3).await.unwrap();
        assert_eq!(receive_now(&mut waiter), Poll::Pending);
        db.close().await.unwrap();
    });
}

/// The waiters of a sequence get the key of a write only once it commits:
/// none from a write that fails, whichever of its operations fails. Not in the
/// Go tests.
#[test]
fn test_db_sequential_keys_notification_failed_write() {
    Runtime::block_on_compio(|runtime| async move {
        let request = puts(vec![sequential("a", &[1])]);
        let mut failures = 0;
        for n in 1.. {
            let stores = Stores::new(runtime.clone(), true);
            let mut db = stores.open(Encoder::Natural).await;
            let mut waiter = db.reader().sequence_updates(b"a").await.unwrap();
            let ops = stores.fs.ops();
            stores.fs.fail_at(n);
            let written = write(&mut db, &request, 0).await;
            stores.fs.stop_failing();
            let failed = stores.fs.ops() - ops >= n;
            let errored = written.is_err();
            match written {
                Ok(_) => {
                    let key = seq_key("a", &[1]);
                    assert_eq!(receive_now(&mut waiter), received(key), "{n}");
                }
                Err(err) => {
                    assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
                    assert_eq!(receive_now(&mut waiter), Poll::Pending, "{n}");
                }
            }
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

/// A waiter starts from the highest key of its sequence, which takes values up
/// to the max of a u64: past the max of an i64 too.
#[test]
fn test_db_get_sequence_updates_above_max_int64() {
    for encoder in [Encoder::Natural, Encoder::Hierarchical] {
        simulate(async move |stores| {
            let mut db = stores.open(encoder).await;
            for delta in [5, 1 << 63] {
                write(&mut db, &puts(vec![sequential("a", &[delta])]), 0)
                    .await
                    .unwrap();
            }
            let mut waiter = db.reader().sequence_updates(b"a").await.unwrap();
            let last = seq_key("a", &[5 + (1 << 63)]);
            assert_eq!(receive_now(&mut waiter), received(last), "{encoder:?}");
            db.close().await.unwrap();
        });
    }
}

/// A waiter starts from the last key of its sequence: when reading it fails,
/// the request fails, and leaves no waiter behind. Go makes the table of the
/// sequence unreadable, or fails the scan; the simulated filesystem fails each
/// of the operations of the read in turn, from a cache that is empty.
#[test]
fn test_db_get_sequence_updates_read_failure() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        // The keys of the sequence, in a table of their own
        for value in [1, 2] {
            put_raw(&db, seq_key("a", &[value]).as_bytes(), &entry_of("x")).await;
        }
        db.reader.inner.kv.flush().await.unwrap();
        flush_notification_batch(&mut db).await;
        db.close().await.unwrap();

        let mut failures = 0;
        for n in 1.. {
            let db = open(&stores.cold_factory(), NAMESPACE, 1, None).await;
            let ops = stores.fs.ops();
            stores.fs.fail_at(n);
            let waiter = db.reader().sequence_updates(b"a").await;
            stores.fs.stop_failing();
            let failed = stores.fs.ops() - ops >= n;
            match waiter {
                Ok(mut waiter) => {
                    let last = seq_key("a", &[2]);
                    assert_eq!(receive_now(&mut waiter), received(last), "{n}");
                }
                Err(err) => {
                    assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
                    assert!(
                        sequences(&db.reader.inner.sequence_waiters).is_empty(),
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
