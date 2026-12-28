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

use std::path::Path;
use std::task::Poll;

use oxia_key::compare::Encoder;
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;
use roble::Fs;
use roble::sim::SimFs;

use super::super::*;
use super::DirFs;
use super::fixtures::*;
use crate::DbError;
use crate::kvstore::Comparison;
use crate::kvstore::Comparison::{Ceiling, Equal, Floor, Higher, Lower};
use crate::tests::poll_now;

#[compio::test]
async fn test_kv_double_open() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        let err = factory
            .new_kv(NAMESPACE, 1, Some(Encoder::Natural))
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                DbError::Open {
                    source: roble::Error::Locked,
                    ..
                }
            ),
            "{err}"
        );
        kv.close().await.unwrap();
    })
    .await;
}

/// A key of a closed store is there when it opens again, after a crash too:
/// without its log, the store is durable at a flush, which closing it does.
#[compio::test]
async fn test_kv_durability() {
    simulate(async |factory, fs| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        let mut batch = kv.write_batch();
        batch.put(b"a", b"0").unwrap();
        batch.commit().await.unwrap();
        kv.close().await.unwrap();

        fs.crash();
        let kv = new_kv(&factory, Encoder::Natural).await;
        assert_eq!(get(&kv, b"a", Equal).await, found("a", "0"));
        kv.close().await.unwrap();
    })
    .await;
}

/// A power loss keeps a store that was just made, with what it flushed: the names of its directory and of that of the
/// namespace are durable. Those that it found there are synced too, as the process that made them may have died before.
#[compio::test]
async fn test_kv_survives_a_crash_after_its_creation() {
    for is_made in [false, true] {
        simulate_on(DirFs::default(), async |factory, fs| {
            if is_made {
                // The directory of the data is a volume, or made durably before
                let data_dir = &factory.config.data_dir;
                fs.mkdir_all(data_dir).await.unwrap();
                fs.sync_dir(Path::new(".")).await.unwrap();
                fs.mkdir_all(&factory.dir(NAMESPACE, 1)).await.unwrap();
            }
            let kv = new_kv(&factory, Encoder::Natural).await;
            let mut batch = kv.write_batch();
            batch.put(b"a", b"0").unwrap();
            batch.commit().await.unwrap();
            kv.flush().await.unwrap();
            // Dropped without closing it, as its process dies
            drop(kv);
            fs.crash();

            let kv = new_kv(&factory, Encoder::Natural).await;
            assert_eq!(get(&kv, b"a", Equal).await, found("a", "0"), "{is_made}");
            kv.close().await.unwrap();
        })
        .await;
    }
}

#[compio::test]
async fn test_kv_simple() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Hierarchical).await;
        let mut batch = kv.write_batch();
        batch.put(b"a", b"0").unwrap();
        batch.put(b"b", b"1").unwrap();
        batch.put(b"c", b"2").unwrap();
        batch.commit().await.unwrap();

        assert_eq!(get(&kv, b"a", Equal).await, found("a", "0"));
        assert_eq!(get(&kv, b"b", Equal).await, found("b", "1"));
        assert_eq!(get(&kv, b"c", Equal).await, found("c", "2"));
        assert_eq!(get(&kv, b"non-existing", Equal).await, None);

        let mut batch = kv.write_batch();
        batch.put(b"a", b"00").unwrap();
        batch.put(b"b", b"11").unwrap();
        batch.put(b"d", b"22").unwrap();
        batch.delete(b"c").unwrap();
        batch.commit().await.unwrap();

        assert_eq!(get(&kv, b"a", Equal).await, found("a", "00"));
        assert_eq!(get(&kv, b"b", Equal).await, found("b", "11"));
        assert_eq!(get(&kv, b"c", Equal).await, None);
        assert_eq!(get(&kv, b"d", Equal).await, found("d", "22"));
        kv.close().await.unwrap();
    })
    .await;
}

/// The store records Go's metrics of its reads and its writes, under the
/// labels of its shard.
#[compio::test]
async fn test_kv_read_write_ops_metrics() {
    simulate(async |factory, _| {
        let kv = factory
            .new_kv("kv-metrics", 1, Some(Encoder::Hierarchical))
            .await
            .unwrap();
        let mut batch = kv.write_batch();
        batch.put(b"a", b"0").unwrap();
        batch.put(b"b", b"1").unwrap();
        batch.put(b"c", b"2").unwrap();
        batch.commit().await.unwrap();

        for key in [b"a", b"b", b"c", b"a"] {
            assert!(get(&kv, key, Equal).await.is_some());
        }
        assert_eq!(get(&kv, b"non-existing", Equal).await, None);

        let value = |name| kv_metric(name, "kv-metrics");
        assert_eq!(value("oxia_server_kv_write_ops_count_total"), Some(3.0));
        assert_eq!(value("oxia_server_kv_read_ops_count_total"), Some(5.0));
        assert_eq!(value("oxia_server_kv_read_bytes_total"), Some(4.0));
        assert_eq!(
            value("oxia_server_kv_read_latency_seconds_count"),
            Some(5.0)
        );
        assert_eq!(
            value("oxia_server_kv_batch_commit_latency_seconds_count"),
            Some(1.0)
        );
        assert_eq!(value("oxia_server_kv_batch_count_count"), Some(1.0));
        assert_eq!(value("oxia_server_kv_batch_count_sum"), Some(3.0));
        assert_eq!(value("oxia_server_kv_batch_size_bytes_count"), Some(1.0));
        assert!(value("oxia_server_kv_write_bytes_total").unwrap() > 0.0);
        assert_eq!(value("oxia_server_kv_write_errors_count_total"), Some(0.0));
        assert_eq!(value("oxia_server_kv_read_errors_count_total"), Some(0.0));
        kv.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_kv_floor_ceiling() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        for comparison in [Floor, Ceiling, Lower, Higher] {
            assert_eq!(get(&kv, b"e", comparison).await, None, "{comparison:?}");
        }

        // Without "b"
        let values = [("a", "0"), ("c", "2"), ("d", "3"), ("e", "4")];
        let mut batch = kv.write_batch();
        for (key, value) in values {
            batch.put(key.as_bytes(), value.as_bytes()).unwrap();
        }
        batch.commit().await.unwrap();

        // The keys that Equal, Floor, Ceiling, Lower and Higher find
        let value = |key| values.iter().find(|(k, _)| *k == key).unwrap().1;
        for (key, keys) in [
            ("a", [Some("a"), Some("a"), Some("a"), None, Some("c")]),
            ("b", [None, Some("a"), Some("c"), Some("a"), Some("c")]),
            ("c", [Some("c"), Some("c"), Some("c"), Some("a"), Some("d")]),
            ("d", [Some("d"), Some("d"), Some("d"), Some("c"), Some("e")]),
            ("e", [Some("e"), Some("e"), Some("e"), Some("d"), None]),
        ] {
            for (comparison, expected) in
                [Equal, Floor, Ceiling, Lower, Higher].into_iter().zip(keys)
            {
                let expected = expected.and_then(|key| found(key, value(key)));
                let context = format!("{comparison:?} {key}");
                assert_eq!(
                    get(&kv, key.as_bytes(), comparison).await,
                    expected,
                    "{context}"
                );
            }
        }
        kv.close().await.unwrap();
    })
    .await;
}

/// Nothing sorts below the empty key: its floor is the empty key itself when
/// it exists, and its lower is never found.
#[compio::test]
async fn test_kv_get_empty_key() {
    simulate(async |factory, _| {
        for (shard, encoder) in ENCODERS.into_iter().enumerate() {
            let kv = factory
                .new_kv(NAMESPACE, shard as i64, Some(encoder))
                .await
                .unwrap();
            put_all(&kv, &[b"a", b"b", b"c"]).await;
            for (comparison, expected) in [
                (Floor, None),
                (Lower, None),
                (Ceiling, Some("a")),
                (Higher, Some("a")),
            ] {
                let key = get_key(&kv, b"", comparison, NO_INTERNAL_KEYS).await;
                assert_eq!(
                    key.as_deref(),
                    expected,
                    "{} {comparison:?}",
                    encoder.name()
                );
            }

            put_all(&kv, &[b""]).await;
            for (comparison, expected) in [
                (Floor, Some("")),
                (Lower, None),
                (Ceiling, Some("")),
                (Higher, Some("a")),
            ] {
                let key = get_key(&kv, b"", comparison, NO_INTERNAL_KEYS).await;
                assert_eq!(
                    key.as_deref(),
                    expected,
                    "{} {comparison:?}",
                    encoder.name()
                );
            }
            kv.close().await.unwrap();
        }
    })
    .await;
}

/// The gets seek over the internal keys in both directions, onto the regular
/// keys on their other side.
#[compio::test]
async fn test_kv_get_across_internal_region_natural() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        put_all(
            &kv,
            &[
                b"a",
                b"__oxia/notifications/0001",
                b"__oxia/notifications/0002",
                KEY_AFTER_INTERNAL_REGION,
            ],
        )
        .await;

        // Ceiling and Higher land on the regular key after the internal keys
        let after = Some(text(KEY_AFTER_INTERNAL_REGION));
        assert_eq!(get_key(&kv, b"b", Ceiling, NO_INTERNAL_KEYS).await, after);
        assert_eq!(get_key(&kv, b"a", Higher, NO_INTERNAL_KEYS).await, after);

        // Lower and Floor, on the one before them
        let before = Some(text(b"a"));
        assert_eq!(
            get_key(&kv, KEY_AFTER_INTERNAL_REGION, Lower, NO_INTERNAL_KEYS).await,
            before
        );
        assert_eq!(
            get_key(&kv, b"\xff\xffy", Floor, NO_INTERNAL_KEYS).await,
            before
        );

        // With the internal keys, the ceiling is the first of them
        let first = Some(text(b"__oxia/notifications/0001"));
        assert_eq!(get_key(&kv, b"b", Ceiling, SHOW_INTERNAL_KEYS).await, first);
        kv.close().await.unwrap();
    })
    .await;
}

/// With the hierarchical encoding the internal keys sort last: a ceiling past
/// the regular keys finds none.
#[compio::test]
async fn test_kv_get_past_internal_region_hierarchical() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Hierarchical).await;
        put_all(
            &kv,
            &[
                b"a",
                b"__oxia/notifications/0001",
                b"__oxia/notifications/0002",
            ],
        )
        .await;

        assert_eq!(get_key(&kv, b"b", Ceiling, NO_INTERNAL_KEYS).await, None);
        let first = Some(text(b"__oxia/notifications/0001"));
        assert_eq!(get_key(&kv, b"b", Ceiling, SHOW_INTERNAL_KEYS).await, first);
        kv.close().await.unwrap();
    })
    .await;
}

/// A floor read answers at one point in time, though a batch that puts "d"
/// and deletes "c" commits while it waits on the disk: the floor of "d" is "c"
/// before the batch, and "d" after it, never "a". Floor is one read of
/// roble's, which sees the store as it was when it started: "c". Go makes an
/// exact get, which misses "d", and then a search of "d" and the keys below
/// it, which finds "d" once the batch commits between the two.
#[compio::test]
async fn test_kv_get_floor_reads_one_point_in_time() {
    simulate(async |factory, fs| {
        let kv = new_cold_kv(&factory, 1, &[b"a", b"c", b"e"]).await;
        let mut buf = GetBuf::new();
        let get = kv.get(b"d", Floor, NO_INTERNAL_KEYS, &mut buf);
        let (hit, waits) = run_with_disk_waits(&fs, get, async |wait| {
            if wait == 1 {
                put_and_delete(&kv, b"d", b"c").await;
            }
        })
        .await;
        let floor = hit.unwrap().then(|| (text(buf.key()), text(buf.value())));
        assert_eq!(floor, found("c", "v-c"));
        assert!(waits > 0);
        kv.close().await.unwrap();
    })
    .await;
}

/// The floor of an internal key is the key itself when it exists, even without
/// the internal keys, which are left out only below it.
#[compio::test]
async fn test_kv_get_floor_of_internal_key() {
    const FIRST: &[u8] = b"__oxia/notifications/0001";
    const MISSING: &[u8] = b"__oxia/notifications/0002";
    simulate(async |factory, _| {
        for (shard, encoder) in ENCODERS.into_iter().enumerate() {
            let kv = factory
                .new_kv(NAMESPACE, shard as i64, Some(encoder))
                .await
                .unwrap();
            put_all(&kv, &[FIRST, b"__oxia/notifications/0003"]).await;
            // Before a regular key is put below the internal keys, and after
            let a: &[u8] = b"a";
            for below in [None, Some(a)] {
                if let Some(key) = below {
                    put_all(&kv, &[key]).await;
                }
                for (key, config, expected) in [
                    (FIRST, NO_INTERNAL_KEYS, Some(FIRST)),
                    (MISSING, NO_INTERNAL_KEYS, below),
                    (MISSING, SHOW_INTERNAL_KEYS, Some(FIRST)),
                ] {
                    let context = format!(
                        "{} {} {config:?}, below: {:?}",
                        encoder.name(),
                        text(key),
                        below.map(text)
                    );
                    assert_eq!(
                        get_key(&kv, key, Floor, config).await,
                        expected.map(text),
                        "{context}"
                    );
                }
            }
            kv.close().await.unwrap();
        }
    })
    .await;
}

#[compio::test]
async fn test_kv_compacts_l0_from_two_sublevels_as_pebble() {
    simulate(async |factory, _fs| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        put_all(&kv, &[b"a", b"c"]).await;
        kv.flush().await.unwrap();
        assert_eq!(kv.db.levels().unwrap()[0].sublevels, 1);
        put_all(&kv, &[b"b", b"c"]).await;
        kv.flush().await.unwrap();
        let levels = kv.db.levels().unwrap();
        assert!(levels[0].tables.is_empty());
        assert_eq!(levels.iter().map(|l| l.tables.len()).sum::<usize>(), 1);
        assert_eq!(get(&kv, b"c", Equal).await, found("c", "v-c"));
        kv.close().await.unwrap();
    })
    .await;
}

/// The exact match of a floor read doesn't read the keys below it: "e", in
/// the memtable, is found without an operation of the filesystem, where the
/// tables of "b", and of "c" and "d", are. Go makes the table of "c" and "d"
/// unreadable.
#[compio::test]
async fn test_kv_get_floor_exact_match_does_not_read_lower_keys() {
    simulate(async |factory, fs| {
        new_kv_with_two_tables(&factory).await;
        // Opened by a factory whose caches are empty
        let cold = cold(&factory);
        let kv = cold.new_kv(NAMESPACE, 1, None).await.unwrap();
        put_all(&kv, &[b"e"]).await;
        let ops = fs.ops();
        assert_eq!(get(&kv, b"e", Floor).await, found("e", "v-e"));
        assert_eq!(fs.ops(), ops);
        kv.close().await.unwrap();
    })
    .await;
}

/// A get that lands on an internal key it leaves out reads past the internal
/// keys at one point in time, whenever a batch commits while it waits on the
/// disk: it finds the key past them before the batch, or the one that the
/// batch puts, never none. The batch commits at each wait in turn. While the
/// get's first read waits, the get then reads again on a snapshot, which has
/// the batch. While its read on the snapshot waits, on a table made after its
/// first read, the snapshot doesn't have the batch, and two reads of the store
/// would: the first on an internal key, before the batch, and the second past
/// them, after it, where the batch deleted the only key. Not in the Go tests,
/// where one iterator makes both reads.
#[compio::test]
async fn test_kv_get_past_internal_keys_reads_one_view() {
    simulate(async |factory, fs| {
        let keys: [&[u8]; 3] = [
            b"a",
            b"__oxia/notifications/0001",
            KEY_AFTER_INTERNAL_REGION,
        ];
        // The internal keys on both sides of the one above, in a table of
        // their own: the read on the snapshot opens it from the disk
        let table: [&[u8]; 2] = [b"__oxia/notifications/0000", b"__oxia/notifications/0002"];
        // The comparison and its key, and the key that the batch puts. The
        // batch deletes the key past the internal keys.
        let cases: [(Comparison, &[u8], &[u8]); 4] = [
            (Ceiling, b"b", b"c"),
            (Higher, b"a", b"c"),
            (Lower, KEY_AFTER_INTERNAL_REGION, b"\xff\xffy"),
            (Floor, b"\xff\xffy", b"\xff\xffy"),
        ];
        let expected = |key: &[u8]| Some((text(key), text(&[b"v-", key].concat())));
        let mut shard = 0;
        for (comparison, key, put) in cases {
            let past: &[u8] = match comparison {
                Ceiling | Higher => KEY_AFTER_INTERNAL_REGION,
                _ => b"a",
            };
            let mut batch_after_snapshot = false;
            for n in 1.. {
                shard += 1;
                let kv = new_cold_kv(&factory, shard, &keys).await;
                let mut buf = GetBuf::new();
                let get = kv.get(key, comparison, NO_INTERNAL_KEYS, &mut buf);
                let (hit, waits) = run_with_disk_waits(&fs, get, async |wait| {
                    if wait == 1 {
                        put_all(&kv, &table).await;
                        kv.flush().await.unwrap();
                    }
                    if wait == n {
                        put_and_delete(&kv, put, past).await;
                    }
                })
                .await;
                let found = hit.unwrap().then(|| (text(buf.key()), text(buf.value())));
                let context = format!("{comparison:?}, the batch at wait {n}");
                assert!(
                    found == expected(past) || found == expected(put),
                    "{context}: {found:?}"
                );
                batch_after_snapshot |= waits >= n && found == expected(past);
                kv.close().await.unwrap();
                if waits < n {
                    break;
                }
            }
            assert!(batch_after_snapshot, "{comparison:?}");
        }
    })
    .await;
}

/// Once its buffers have grown and the blocks it reads are in the cache, a get
/// allocates nothing, whatever it compares and whichever keys it shows (D39),
/// but when it lands on an internal key that it leaves out, with regular keys
/// on their other side: it reads again on a snapshot, and allocates what
/// making the snapshot does. Not in the Go tests.
#[compio::test]
#[cfg(not(target_env = "msvc"))]
async fn test_kv_get_allocations() {
    // The gets that read again on a snapshot, without the internal keys. With
    // the natural encoding, Floor and Lower land on "__oxia/a" from the keys
    // after it. With the hierarchical one, Lower reads below the internal keys
    // from the start, and Floor lands on "__oxia/a" from "__oxia/b".
    let on_snapshot: [(Encoder, &[u8], Comparison); 5] = [
        (Encoder::Natural, b"__oxia/b", Floor),
        (Encoder::Natural, b"__oxia/b", Lower),
        (Encoder::Natural, b"\xff\xffy", Floor),
        (Encoder::Natural, b"\xff\xffy", Lower),
        (Encoder::Hierarchical, b"__oxia/b", Floor),
    ];
    simulate(async |factory, _| {
        for (shard, encoder) in ENCODERS.into_iter().enumerate() {
            let kv = factory
                .new_kv(NAMESPACE, shard as i64, Some(encoder))
                .await
                .unwrap();
            put_all(
                &kv,
                &[
                    b"a",
                    b"c",
                    b"__oxia/a",
                    KEY_BEFORE_INTERNAL_REGION,
                    KEY_AFTER_INTERNAL_REGION,
                ],
            )
            .await;
            kv.flush().await.unwrap();
            let (made, _) = allocated_bytes(|| kv.db.snapshot().unwrap());

            let mut buf = GetBuf::new();
            let keys: [&[u8]; 4] = [b"b", b"c", b"__oxia/b", b"\xff\xffy"];
            for key in keys {
                for comparison in [Equal, Floor, Ceiling, Lower, Higher] {
                    for config in [NO_INTERNAL_KEYS, SHOW_INTERNAL_KEYS] {
                        kv.get(key, comparison, config, &mut buf).await.unwrap();
                        let (n, poll) =
                            allocated_bytes(|| poll_now(kv.get(key, comparison, config, &mut buf)));
                        let context =
                            format!("{} {comparison:?} {} {config:?}", encoder.name(), text(key));
                        assert!(matches!(poll, Poll::Ready(Ok(_))), "{context}");
                        let snapshot = config == NO_INTERNAL_KEYS
                            && on_snapshot.contains(&(encoder, key, comparison));
                        let expected = if snapshot { made } else { 0 };
                        assert_eq!(n, expected, "{context}: bytes allocated");
                    }
                }
            }
            kv.close().await.unwrap();
        }
    })
    .await;
}

/// A get fails, or finds what it finds when nothing fails, when one of the
/// operations of the filesystem fails as it reads the store: Go makes a table
/// unreadable, and the simulated filesystem fails each operation in turn. The
/// same for the batch's `find_lower`.
#[compio::test]
async fn test_kv_get_and_find_lower_read_failure() {
    simulate(async |factory, fs| {
        new_kv_with_two_tables(&factory).await;
        for (comparison, key) in [
            (Floor, "c"),
            (Floor, "e"),
            (Ceiling, "c"),
            (Lower, "e"),
            (Higher, "c"),
            (Higher, "b"),
        ] {
            assert_read_failures(&factory, &fs, async |kv: &Kv<SimFs>| {
                let mut buf = GetBuf::new();
                let found = kv
                    .get(key.as_bytes(), comparison, NO_INTERNAL_KEYS, &mut buf)
                    .await?;
                Ok(found.then(|| text(buf.key())))
            })
            .await;
        }
        assert_read_failures(&factory, &fs, async |kv: &Kv<SimFs>| {
            kv.write_batch().find_lower(b"e").await
        })
        .await;
    })
    .await;
}

#[compio::test]
async fn test_kv_compare_keys() {
    let keys: [&[u8]; 9] = [
        b"/",
        b"a",
        b"a.c",
        b"a/",
        b"a/y/z",
        b"a0",
        b"b/x",
        b"__oxia/term",
        b"__oxia/idx/i/a\x01a",
    ];
    simulate(async |factory, _| {
        for (shard, encoder) in ENCODERS.into_iter().enumerate() {
            let kv = factory
                .new_kv(NAMESPACE, shard as i64, Some(encoder))
                .await
                .unwrap();
            // The keys compare in the order the store returns them
            put_all(&kv, &keys).await;
            let sorted = scan_all_keys(&kv, SHOW_INTERNAL_KEYS).await;
            assert_eq!(sorted.len(), keys.len());
            for (i, a) in sorted.iter().enumerate() {
                for (j, b) in sorted.iter().enumerate() {
                    let context = format!("{} {} {}", encoder.name(), text(a), text(b));
                    assert_eq!(compare(&kv, a, b), i.cmp(&j), "{context}");
                }
            }
            kv.close().await.unwrap();
        }
    })
    .await;
}

/// A store opened without a key encoding keeps the one it has, and is
/// hierarchical when it is new.
#[compio::test]
async fn test_kv_key_sorting() {
    simulate(async |factory, _| {
        let kv = factory.new_kv(NAMESPACE, 0, None).await.unwrap();
        assert_eq!(kv.encoder(), Encoder::Hierarchical);
        kv.close().await.unwrap();

        for (shard, encoder) in ENCODERS.into_iter().enumerate() {
            for open in [Some(encoder), None] {
                let kv = factory
                    .new_kv(NAMESPACE, shard as i64 + 1, open)
                    .await
                    .unwrap();
                assert_eq!(kv.encoder(), encoder, "opened with {open:?}");
                kv.close().await.unwrap();
            }
        }
    })
    .await;
}

/// The hierarchical encoding sorts the keys of the dataset as Go's comparer
/// does. From `TestCompareWithDataset`, without the comparer, which Rust
/// doesn't have.
#[compio::test]
async fn test_compare_with_dataset() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Hierarchical).await;
        for (left, right, expected) in [
            ("aaa", "aaa", 0),
            ("aaa", "zzzzz", -1),
            ("bbbbb", "aaaaa", 1),
            ("aaaaa", "", 1),
            ("", "aaaaaa", -1),
            ("", "", 0),
            ("aaaaa", "aaaaaaaaaaa", -1),
            ("aaaaaaaaaaa", "aaa", 1),
            ("a", "/", -1),
            ("/", "a", 1),
            ("/aaaa", "/bbbbb", -1),
            ("/aaaa", "/aa/a", -1),
            ("/aaaa/a", "/aaaa/b", -1),
            ("/aaaa/a/a", "/bbbbbbbbbb", 1),
            ("/aaaa/a/a", "/aaaa/bbbbbbbbbb", 1),
            ("/a/b/a/a/a", "/a/b/a/b", 1),
            ("/a", "/b", -1),
            ("/a", "/a/", -1),
            ("/a/", "/a//", -1),
            ("/a/a-2", "/b/c", -1),
            ("/", "/a", -1),
            ("/a", "//", -1),
            ("/b", "//", -1),
            ("//", "/a/a-1", -1),
            ("/a/a-1", "/a//", -1),
            ("/a//", "/b/c", -1),
        ] {
            let order = compare(&kv, left.as_bytes(), right.as_bytes());
            assert_eq!(order as i8, expected, "{left} ? {right}");
        }
        kv.close().await.unwrap();
    })
    .await;
}

/// The store closes, and opens again, when the flush before it fails.
#[compio::test]
async fn test_kv_close_closes_db_when_flush_fails() {
    simulate(async |factory, fs| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        put_all(&kv, &[b"a"]).await;
        fs.fail_at(1);
        let err = kv.close().await.unwrap_err();
        assert!(err.to_string().contains("simulated failure"), "{err}");
        fs.stop_failing();

        let kv = new_kv(&factory, Encoder::Natural).await;
        kv.close().await.unwrap();
    })
    .await;
}

/// Deleting a store removes its files, the marker of its encoding too, and
/// leaves its directory, empty: a store opens there with any encoding, and
/// without keys. Not in the Go tests.
#[compio::test]
async fn test_kv_delete() {
    simulate(async |factory, fs| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        put_all(&kv, &[b"a"]).await;
        kv.flush().await.unwrap();
        assert!(kv.disk_usage().await.unwrap() > 0);
        kv.delete().await.unwrap();
        let dir = factory.dir(NAMESPACE, 1);
        assert!(fs.list(&dir).await.unwrap().is_empty());

        let kv = factory.new_kv(NAMESPACE, 1, None).await.unwrap();
        assert_eq!(kv.encoder(), Encoder::Hierarchical);
        assert_eq!(get(&kv, b"a", Equal).await, None);
        kv.close().await.unwrap();
    })
    .await;
}
