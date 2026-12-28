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

use std::task::Poll;

use oxia_ds_key::compare::Encoder;
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;
use roble::sim::SimFs;

use super::super::*;
use super::fixtures::*;
use crate::DbError;
use crate::kvstore::Comparison::{Ceiling, Equal, Floor, Higher, Lower};
use crate::tests::poll_now;

/// The hierarchical encoding keeps the keys with a prefix in one range for
/// each level, with other keys between the ranges: here, the entries of the
/// neighbouring indexes and other internal keys. However it is positioned and
/// moved, the iterator returns the keys with the prefix that sort before its
/// end, and only them, in the order of the store.
#[compio::test]
async fn test_kv_key_prefix_iterator() {
    let mut keys: Vec<Vec<u8>> = [
        "a",
        "b/c",
        "/a",
        "/a/b",
        "//",
        "__oxia/term",
        "__oxia/session/0001",
        "__oxia/session/0001/k",
        "__oxia/notifications/0001",
    ]
    .iter()
    .map(|key| key.as_bytes().to_vec())
    .collect();
    for index in ["a", "b", "c"] {
        let secondary_keys: &[&str] = if index == "b" {
            // Levels where only the neighbouring indexes have entries
            &["", "x", "/", "x/y", "x/y/z/w/v"]
        } else {
            &["", "x", "/", "x/y", "x/y/z", "x/y/z/w", "x/y/z/w/v"]
        };
        for secondary_key in secondary_keys {
            keys.push(format!("__oxia/idx/{index}/{secondary_key}\x01p").into_bytes());
        }
    }
    let mut probes: Vec<Vec<u8>> = [
        "",
        "zzz",
        "__oxia/idx/b/",
        "__oxia/idx/b/x/y/y\x01",
        "__oxia/idx/b/x/y/z/w/v/u\x01",
    ]
    .iter()
    .map(|probe| probe.as_bytes().to_vec())
    .collect();
    probes.extend(keys.iter().cloned());

    simulate(async |factory, _| {
        for (shard, encoder) in ENCODERS.into_iter().enumerate() {
            let kv = factory
                .new_kv(NAMESPACE, shard as i64, Some(encoder))
                .await
                .unwrap();
            put_all(&kv, &slices(&keys)).await;
            let all = scan_all_keys(&kv, SHOW_INTERNAL_KEYS).await;

            let prefixes: [&[u8]; 5] = [
                b"__oxia/idx/b/",
                b"__oxia/idx/",
                b"__oxia/idx/missing/",
                b"/",
                b"/a/",
            ];
            for prefix in prefixes {
                // The first probe, the empty key, is no end
                for end in &probes {
                    let expected: Vec<&Vec<u8>> = all
                        .iter()
                        .filter(|key| {
                            key.starts_with(prefix)
                                && (end.is_empty() || compare(&kv, key, end).is_lt())
                        })
                        .collect();
                    let context = format!("{} {} end {}", encoder.name(), text(prefix), text(end));

                    let mut it = kv.key_prefix_iterator(prefix, end).unwrap();
                    let mut found = Vec::new();
                    let mut valid = it.seek_ge(prefix).await.unwrap();
                    while valid {
                        found.push(text(it.key()));
                        valid = it.next().await.unwrap();
                    }
                    assert!(!it.is_valid(), "{context}");
                    assert_eq!(found, texts(&expected), "{context}");

                    for probe in &probes {
                        // The position of the first key with the prefix at or after the probe
                        let n = expected.partition_point(|key| compare(&kv, key, probe).is_lt());
                        let context = format!("{context}, probe {}", text(probe));

                        it.seek_ge(probe).await.unwrap();
                        assert_iterator_at(&it, &expected, Some(n), &format!("{context}, seek_ge"));
                        it.prev().await.unwrap();
                        assert_iterator_at(
                            &it,
                            &expected,
                            n.checked_sub(1),
                            &format!("{context}, seek_ge, prev"),
                        );

                        it.seek_lt(probe).await.unwrap();
                        assert_iterator_at(
                            &it,
                            &expected,
                            n.checked_sub(1),
                            &format!("{context}, seek_lt"),
                        );
                        it.next().await.unwrap();
                        assert_iterator_at(
                            &it,
                            &expected,
                            Some(n),
                            &format!("{context}, seek_lt, next"),
                        );
                    }
                }
            }
            kv.close().await.unwrap();
        }
    })
    .await;
}

#[compio::test]
async fn test_kv_key_prefix_iterator_seeks_over_other_keys() {
    let deep = "x/".repeat(50);
    let first = "__oxia/idx/b/k".to_string();
    let last = format!("__oxia/idx/b/{deep}k");
    let mut keys = vec![first.clone().into_bytes(), last.clone().into_bytes()];
    for i in 0..1000 {
        keys.push(format!("__oxia/idx/c/{i:04}").into_bytes());
        keys.push(format!("__oxia/idx/a/{deep}{i:04}").into_bytes());
    }
    simulate(async |factory, fs| {
        let kv = new_kv(&factory, Encoder::Hierarchical).await;
        put_all(&kv, &slices(&keys)).await;
        kv.flush().await.unwrap();
        kv.close().await.unwrap();
        let open = async || {
            let cold = cold(&factory);
            cold.new_kv(NAMESPACE, 1, None).await.unwrap()
        };

        let kv = open().await;
        let mut it = kv
            .range_scan(first.as_bytes(), b"", SHOW_INTERNAL_KEYS)
            .await
            .unwrap();
        assert!(it.is_valid());
        let read = fs.bytes_read();
        let mut stepped = 0;
        while it.next().await.unwrap() && it.key() != last.as_bytes() {
            stepped += 1;
        }
        let step_read = fs.bytes_read() - read;
        assert_eq!(stepped, 2000);
        drop(it);
        kv.close().await.unwrap();

        let moves: [(&str, &str); 2] = [(&first, &last), (&last, &first)];
        for (from, to) in moves {
            let kv = open().await;
            let mut it = kv.key_prefix_iterator(b"__oxia/idx/b/", b"").unwrap();
            assert!(it.seek_ge(from.as_bytes()).await.unwrap());
            assert_eq!(text(it.key()), from);
            let read = fs.bytes_read();
            let moved = if from == first {
                it.next().await.unwrap()
            } else {
                it.prev().await.unwrap()
            };
            assert!(moved);
            assert_eq!(text(it.key()), to);
            let move_read = fs.bytes_read() - read;
            assert!(
                move_read * 2 < step_read,
                "from {from}: {move_read} bytes read, {step_read} stepping"
            );
            drop(it);
            kv.close().await.unwrap();
        }
    })
    .await;
}

/// A lookup reads any key of the store as it was when the iterator was made,
/// in the tables as in the memtable: the writes since don't show.
#[compio::test]
async fn test_kv_prefix_iterator_lookup_reads_at_iterator_view() {
    simulate(async |factory, _| {
        for (shard, encoder) in ENCODERS.into_iter().enumerate() {
            let kv = factory
                .new_kv(NAMESPACE, shard as i64, Some(encoder))
                .await
                .unwrap();
            put_all(
                &kv,
                &[b"", b"/a", b"/a/b", b"__oxia/idx/i/x\x01%2Fa", b"zzz"],
            )
            .await;
            kv.flush().await.unwrap();
            put_all(&kv, &[b"/c"]).await;

            let mut it = kv.key_prefix_iterator(b"__oxia/idx/i/", b"").unwrap();
            let mut batch = kv.write_batch();
            batch.put(b"/a", b"updated").unwrap();
            batch.delete(b"/a/b").unwrap();
            batch.delete(b"/c").unwrap();
            batch.put(b"/new", b"new").unwrap();
            batch.commit().await.unwrap();

            let keys: [&[u8]; 5] = [b"", b"/a", b"/a/b", b"/c", b"zzz"];
            for key in keys {
                let value = it.lookup(key).await.unwrap().map(text);
                assert_eq!(
                    value,
                    Some(format!("v-{}", text(key))),
                    "{} {}",
                    encoder.name(),
                    text(key)
                );
            }
            let keys: [&[u8]; 3] = [b"/new", b"/a/", b"/b"];
            for key in keys {
                let value = it.lookup(key).await.unwrap().map(text);
                assert_eq!(value, None, "{} {}", encoder.name(), text(key));
            }

            // The lookups don't move the iterator
            assert!(it.seek_ge(b"__oxia/idx/i/").await.unwrap());
            it.lookup(b"/a").await.unwrap();
            assert_eq!(it.key(), b"__oxia/idx/i/x\x01%2Fa");
            assert!(!it.next().await.unwrap());
            kv.close().await.unwrap();
        }
    })
    .await;
}

/// Once its buffers have grown and the blocks it reads are in the cache, a
/// lookup allocates nothing, whether it finds the key or not, in the tables
/// and in the memtable, with writes since the iterator was made (D39). Not in
/// the Go tests.
#[compio::test]
#[cfg(not(target_env = "msvc"))]
async fn test_kv_prefix_iterator_lookup_allocations() {
    simulate(async |factory, _| {
        for (shard, encoder) in ENCODERS.into_iter().enumerate() {
            let kv = factory
                .new_kv(NAMESPACE, shard as i64, Some(encoder))
                .await
                .unwrap();
            put_all(&kv, &[b"/a", b"/a/b", b"__oxia/idx/i/x\x01%2Fa"]).await;
            kv.flush().await.unwrap();
            put_all(&kv, &[b"/c", b"/d"]).await;

            let mut it = kv.key_prefix_iterator(b"__oxia/idx/i/", b"").unwrap();
            let mut batch = kv.write_batch();
            batch.put(b"/a", b"updated").unwrap();
            batch.delete(b"/c").unwrap();
            batch.put(b"/new", b"new").unwrap();
            batch.commit().await.unwrap();

            // In the tables, in the memtable, and in neither, each with a
            // write since the iterator was made and without
            let keys: [(&[u8], bool); 6] = [
                (b"/a", true),
                (b"/a/b", true),
                (b"/c", true),
                (b"/d", true),
                (b"/new", false),
                (b"/b", false),
            ];
            // The first round grows the buffers and reads the blocks
            for round in 0..2 {
                for (key, found) in keys {
                    let (n, poll) = allocated_bytes(|| poll_now(it.lookup(key)));
                    let context = format!("{} round {round} {}", encoder.name(), text(key));
                    let Poll::Ready(Ok(value)) = poll else {
                        panic!("{context}");
                    };
                    let want = found.then(|| format!("v-{}", text(key)));
                    assert_eq!(value.map(text), want, "{context}");
                    assert!(round == 0 || n == 0, "{context}: {n} bytes allocated");
                }
            }
            kv.close().await.unwrap();
        }
    })
    .await;
}

/// A seek visits the regular keys from the one that the comparison finds,
/// moving away from the key: forward for Ceiling and Higher, and back for
/// Floor and Lower. Where Go returns `ErrDBKeyNotFound`, for Lower than the
/// empty key, the iterator is on no key.
#[compio::test]
async fn test_kv_seek() {
    simulate(async |factory, _| {
        for (shard, encoder) in ENCODERS.into_iter().enumerate() {
            let kv = new_seek_scan_kv(&factory, shard, encoder).await;
            let keys = seek_scan_keys(encoder);
            let mut probes = keys.clone();
            let extra: [&[u8]; 6] = [b"b", b"/b", b"a//", b"a//b", b"\xff", b"__oxia/m"];
            probes.extend(extra.iter().map(|probe| probe.to_vec()));

            for probe in &probes {
                let encoded_probe = encoded(encoder, probe);
                for comparison in [Floor, Lower, Ceiling, Higher] {
                    let mut expected: Vec<&Vec<u8>> = keys
                        .iter()
                        .filter(|key| {
                            let order = encoded(encoder, key).cmp(&encoded_probe);
                            match comparison {
                                Floor => order.is_le(),
                                Lower => order.is_lt(),
                                Ceiling => order.is_ge(),
                                _ => order.is_gt(),
                            }
                        })
                        .collect();
                    expected.sort_by_key(|key| encoded(encoder, key));
                    let backward = matches!(comparison, Floor | Lower);
                    if backward {
                        expected.reverse();
                    }

                    let mut it = kv.seek(probe, comparison).await.unwrap();
                    let mut visited = Vec::new();
                    while it.is_valid() {
                        assert!(it.value().starts_with(b"v-"));
                        visited.push(text(it.key()));
                        if backward {
                            it.prev().await.unwrap();
                        } else {
                            it.next().await.unwrap();
                        }
                    }
                    let context = format!("{} {comparison:?} {}", encoder.name(), text(probe));
                    assert_eq!(visited, stored_texts(encoder, &expected), "{context}");
                }
            }
            kv.close().await.unwrap();
        }
    })
    .await;
}

#[compio::test]
async fn test_kv_seek_rejects_unknown_comparison() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        let err = kv.seek(b"a", Equal).await.unwrap_err();
        assert_eq!(err.to_string(), "unsupported comparison type: Equal");
        kv.close().await.unwrap();
    })
    .await;
}

/// A scan that stops returns the stored key to start the next one from, which
/// keeps the position of the last key visited when its decoded key doesn't, and
/// none after the last key.
#[compio::test]
async fn test_kv_scan() {
    simulate(async |factory, _| {
        for (shard, encoder) in ENCODERS.into_iter().enumerate() {
            let kv = new_seek_scan_kv(&factory, shard, encoder).await;
            let keys = seek_scan_keys(encoder);
            let expected = texts(&stored_order(encoder, &keys));

            for limit in 1..=keys.len() + 1 {
                let mut visited = Vec::new();
                let mut start = Vec::new();
                let mut scans = 0;
                loop {
                    let mut count = 0;
                    let next = kv
                        .scan::<DbError>(&start, |key, value| {
                            assert!(value.starts_with(b"v-"));
                            visited.push(text(key));
                            count += 1;
                            Ok(count < limit)
                        })
                        .await
                        .unwrap();
                    scans += 1;
                    let Some(next) = next else {
                        break;
                    };
                    assert_eq!(count, limit);
                    start = next;
                }
                assert_eq!(visited, expected, "{} limit {limit}", encoder.name());
                // A scan that stops on the last key returns no next one
                assert_eq!(
                    scans,
                    keys.len().div_ceil(limit),
                    "{} limit {limit}",
                    encoder.name()
                );
            }

            // The error of a visit stops the scan
            let err = kv
                .scan(b"", |_, _| Err(VisitError::Failure))
                .await
                .unwrap_err();
            assert!(matches!(err, VisitError::Failure), "{err:?}");
            kv.close().await.unwrap();
        }
    })
    .await;
}

/// A scan fails, or visits what it visits when nothing fails, when one of the
/// operations of the filesystem fails as it reads the store: whether it visits
/// all the keys, or stops at the first one and looks for the next.
#[compio::test]
async fn test_kv_scan_read_failure() {
    simulate(async |factory, fs| {
        new_kv_with_two_tables(&factory).await;
        for more in [true, false] {
            assert_read_failures(&factory, &fs, async |kv: &Kv<SimFs>| {
                let mut visited = Vec::new();
                let next = kv
                    .scan::<DbError>(b"", |key, _| {
                        visited.push(text(key));
                        Ok(more)
                    })
                    .await?;
                Ok((visited, next))
            })
            .await;
        }
    })
    .await;
}

/// The iterators fail, or return what they return when nothing fails, when
/// one of the operations of the filesystem fails as they read the store. Not
/// in the Go tests, where an iterator keeps its error.
#[compio::test]
async fn test_kv_iterator_read_failures() {
    simulate(async |factory, fs| {
        new_kv_with_two_tables(&factory).await;
        assert_read_failures(&factory, &fs, async |kv: &Kv<SimFs>| {
            let mut it = kv.range_scan(b"", b"", NO_INTERNAL_KEYS).await?;
            let mut keys = Vec::new();
            while it.is_valid() {
                keys.push(text(it.key()));
                it.next().await?;
            }
            Ok(keys)
        })
        .await;
        assert_read_failures(&factory, &fs, async |kv: &Kv<SimFs>| {
            let mut it = kv
                .key_range_scan_reverse(b"", b"", NO_INTERNAL_KEYS)
                .await?;
            let mut keys = Vec::new();
            while it.is_valid() {
                keys.push(text(it.key()));
                it.prev().await?;
            }
            Ok(keys)
        })
        .await;
        assert_read_failures(&factory, &fs, async |kv: &Kv<SimFs>| {
            let mut it = kv.key_prefix_iterator(b"", b"")?;
            let mut keys = Vec::new();
            let mut valid = it.seek_lt(b"z").await?;
            while valid {
                keys.push(text(it.key()));
                valid = it.prev().await?;
            }
            keys.push(format!("{:?}", it.lookup(b"c").await?.map(text)));
            Ok(keys)
        })
        .await;
    })
    .await;
}

/// Once its buffers have grown and the blocks it reads are in the cache, an
/// iterator allocates nothing to go to either end of its range, or to step to a
/// key, over the internal keys that it hides too (D39). Not in the Go tests.
#[compio::test]
#[cfg(not(target_env = "msvc"))]
async fn test_key_iter_allocations() {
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
                    b"b",
                    b"__oxia/a",
                    KEY_BEFORE_INTERNAL_REGION,
                    KEY_AFTER_INTERNAL_REGION,
                ],
            )
            .await;
            kv.flush().await.unwrap();
            let keys = scan_all_keys(&kv, NO_INTERNAL_KEYS).await;

            let mut it = kv.range_scan(b"", b"", NO_INTERNAL_KEYS).await.unwrap();
            // The first two rounds grow the buffers: roble's scan passes its
            // own from one key to another, and a buffer can meet the longest
            // key only in the second round
            for round in 0..3 {
                let mut moves = vec![allocated_bytes(|| poll_now(it.first()))];
                for _ in 1..keys.len() {
                    moves.push(allocated_bytes(|| poll_now(it.next())));
                }
                for _ in 1..keys.len() {
                    moves.push(allocated_bytes(|| poll_now(it.prev())));
                }
                moves.push(allocated_bytes(|| poll_now(it.last())));
                for (i, (n, poll)) in moves.into_iter().enumerate() {
                    let context = format!("{} round {round} move {i}", encoder.name());
                    assert!(matches!(poll, Poll::Ready(Ok(true))), "{context}");
                    assert!(round < 2 || n == 0, "{context}: {n} bytes allocated");
                }
            }
            drop(it);
            kv.close().await.unwrap();
        }
    })
    .await;
}
