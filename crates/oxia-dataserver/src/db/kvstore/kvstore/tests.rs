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

#![cfg_attr(target_env = "msvc", allow(dead_code, unused_imports))]

use std::cell::RefCell;
use std::fmt::Debug;
use std::path::Path;
use std::pin::pin;
use std::sync::Weak;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use super::super::SnapshotChunk;
use super::Comparison::{Ceiling, Equal, Floor, Higher, Lower};
use super::*;
use crate::db::tests::{GO_BATCH_FEATURES, decode_key, go_batches, poll_now};
use crate::tests::OnDisk;
use buffa::Message;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics};
use opentelemetry_sdk::metrics::reader::MetricReader;
use opentelemetry_sdk::metrics::{
    InstrumentKind, ManualReader, Pipeline, SdkMeterProvider, Temporality,
};
use oxia_proto::proto::StorageEntry;
#[cfg(not(target_env = "msvc"))]
use oxia_runtime::allocation::allocated_bytes;
use oxia_runtime::{Runtime, Simulation};
use roble::roble_format::batch::Batch;
use roble::roble_format::key::Kind;
use roble::sim::SimFs;
use roble::{Disk, WriteBuf};

/// The namespace of the stores of the tests.
pub(in crate::db::kvstore) const NAMESPACE: &str = "default";

const NO_INTERNAL_KEYS: IteratorOpts = IteratorOpts::NO_INTERNAL_KEYS;
const SHOW_INTERNAL_KEYS: IteratorOpts = IteratorOpts::SHOW_INTERNAL_KEYS;

const ENCODERS: [Encoder; 2] = [Encoder::Natural, Encoder::Hierarchical];

/// With the natural encoding, a regular key is stored as it is: a key whose
/// bytes sort after the encoded internal prefix, `ff ff "oxia/"`, is stored
/// after the internal keys, which a scan has to seek over rather than leave
/// out with its upper bound.
const KEY_BEFORE_INTERNAL_REGION: &[u8] = b"\xff\xffa";
const KEY_AFTER_INTERNAL_REGION: &[u8] = b"\xff\xffz";

#[test]
fn test_factory_options_ensure_defaults_fills_missing_fields() {
    let mut options = FactoryOptions {
        data_dir: PathBuf::new(),
        cache_size_mb: 0,
        use_wal: false,
        sync_data: false,
    };
    options.ensure_defaults();
    assert_eq!(options.data_dir, Path::new("data"));
    assert_eq!(options.cache_size_mb, 100);
}

#[test]
fn test_factory_options_ensure_defaults_keeps_set_fields() {
    let mut options = FactoryOptions {
        data_dir: PathBuf::from("/my/data"),
        cache_size_mb: 7,
        use_wal: false,
        sync_data: false,
    };
    let set = options.clone();
    options.ensure_defaults();
    assert_eq!(options, set);
}

/// A store keeps a log of its writes with `use_wal`, which a commit syncs with
/// `sync_data`. Not in the Go tests.
#[test]
fn test_factory_options_wal() {
    for (use_wal, sync_data, wal) in [
        (false, false, Wal::Off),
        (false, true, Wal::Off),
        (true, false, Wal::Buffered),
        (true, true, Wal::Synced),
    ] {
        let options = FactoryOptions {
            use_wal,
            sync_data,
            ..FactoryOptions::default()
        };
        assert_eq!(
            options.wal(),
            wal,
            "use_wal {use_wal}, sync_data {sync_data}"
        );
    }
}

/// The options that are not set take their defaults, which put the stores in
/// `data`. From `TestNewPebbleKVFactoryUsesDefaultOptions`, without the removal
/// of the snapshots, which are not ported yet.
#[test]
fn test_factory_uses_default_options() {
    simulate(async |factory, fs| {
        let options = FactoryOptions {
            data_dir: PathBuf::new(),
            cache_size_mb: 0,
            use_wal: true,
            sync_data: true,
        };
        let factory = Factory::new(factory.env.clone(), options);
        assert_eq!(factory.options, FactoryOptions::default());
        let dir = factory.database_dir(NAMESPACE, 1);
        assert_eq!(dir, Path::new("data/default/shard-1"));

        let kv = factory.new_kv(NAMESPACE, 1, None).await.unwrap();
        put_all(&kv, &[b"a"]).await;
        kv.close().await.unwrap();
        let marker = fs.durable(&dir.join("oxia-key-encoding-format"));
        assert_eq!(marker.as_deref(), Some(b"hierarchical".as_slice()));
    });
}

/// A factory given a meter provider exports roble's metrics through it: those
/// of a store, with the labels that Go gives the metrics of a shard, and those
/// of the cache. The histograms reach the reader through nanometer's
/// `Producer`. Once warm, a get and the moves of an iterator still allocate
/// nothing as they record (D39). Not in the Go tests, whose metrics of a store
/// are Oxia's own (`TestPebbleReadWriteOpsMetrics`).
///
/// The only test with a provider: nanometer exports a metric through the first
/// provider in the process that it was created with, and the reader of a
/// second provider would find none.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_factory_meter_provider_exports_roble_metrics() {
    let reader = Reader(Arc::new(
        ManualReader::builder()
            .with_producer(nanometer::Producer::new())
            .build(),
    ));
    let provider = SdkMeterProvider::builder()
        .with_reader(reader.clone())
        .build();
    simulate(async |factory, _| {
        assert!(format!("{factory:?}").contains("metered: false"));
        let factory = factory.meter_provider(Arc::new(provider));
        assert!(format!("{factory:?}").contains("metered: true"));
        let kv = new_kv(&factory, Encoder::Hierarchical).await;
        put_all(&kv, &[b"a", b"b", b"c"]).await;
        kv.flush().await.unwrap();

        let shard = [
            KeyValue::new("oxia_namespace", NAMESPACE),
            KeyValue::new("shard", 1_i64),
        ];
        let puts = [&shard[..], &[KeyValue::new("roble.operation.type", "put")]].concat();
        assert_eq!(collected(&reader, "roble.write.operations", &puts), 3);
        // The histograms, from nanometer's producer: the time the batch took to
        // write, and its number of entries
        assert_eq!(collected(&reader, "roble.write.duration", &shard), 1);
        assert_eq!(collected(&reader, "roble.write.entries", &shard), 1);
        let blocks = [KeyValue::new("roble.cache", "block")];
        assert_eq!(collected(&reader, "roble.cache.limit", &blocks), 1 << 20);

        // Warm: the blocks in the cache, and the buffers of the iterator grown,
        // which takes it two rounds, as in test_key_iter_allocations
        let moves = async |it: &mut KeyIter<SimFs>| {
            it.seek_ge(b"a").await?;
            it.next().await?;
            it.prev().await?;
            it.seek_lt(b"c").await
        };
        let comparisons = [Equal, Floor, Ceiling, Lower, Higher];
        let mut buf = GetBuf::new();
        let mut it = kv.range_scan(b"", b"", NO_INTERNAL_KEYS).await.unwrap();
        for _ in 0..2 {
            for comparison in comparisons {
                kv.get(b"b", comparison, NO_INTERNAL_KEYS, &mut buf)
                    .await
                    .unwrap();
            }
            moves(&mut it).await.unwrap();
        }
        for comparison in comparisons {
            let (n, poll) =
                allocated_bytes(|| poll_now(kv.get(b"b", comparison, NO_INTERNAL_KEYS, &mut buf)));
            assert!(matches!(poll, Poll::Ready(Ok(true))), "{comparison:?}");
            assert_eq!(n, 0, "the bytes that a get allocates {comparison:?}");
        }
        let (n, poll) = allocated_bytes(|| poll_now(moves(&mut it)));
        assert!(matches!(poll, Poll::Ready(Ok(true))));
        assert_eq!(n, 0, "the bytes that the moves of an iterator allocate");
        drop(it);
        kv.close().await.unwrap();
    });
}

#[test]
fn test_factory_new_kv_rejects_empty_namespace() {
    simulate(async |factory, fs| {
        let err = factory
            .new_kv("", 1, Some(Encoder::Natural))
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "namespace must not be empty");
        // Before anything was created
        assert_eq!(fs.ops(), 0);
    });
}

#[test]
fn test_factory_rejects_invalid_namespace() {
    simulate(async |factory, fs| {
        let err = factory
            .new_kv("../escaped-ns", 7, Some(Encoder::Hierarchical))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("invalid path traversal sequence"),
            "{err}"
        );
        let err = factory
            .new_snapshot_loader("../escaped-ns", 7)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("invalid path traversal sequence"),
            "{err}"
        );
        assert_eq!(fs.ops(), 0);
    });
}

/// The directory of the store can't be created. Go puts a file in its way,
/// which the simulated filesystem doesn't check: its creation fails instead.
#[test]
fn test_factory_new_kv_fails_when_marker_cannot_be_created() {
    simulate(async |factory, fs| {
        // After the backup, the marker and the files of the directory were
        // looked for
        fs.fail_at(4);
        let err = factory
            .new_kv(NAMESPACE, 1, Some(Encoder::Natural))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("(Mkdir)"), "{err}");
    });
}

/// Opening a store fails, or opens it, when one of the operations of the
/// filesystem fails, whichever it is: roble lets the removal of the files that
/// the store no longer needs fail. A store that holds a key opens once the
/// filesystem works again, with its key. Not in the Go tests.
#[test]
fn test_factory_new_kv_fails_on_filesystem_errors() {
    simulate(async |factory, fs| {
        // A new store, in a directory of its own for each operation
        let mut failures = 0;
        for n in 1.. {
            let ops = fs.ops();
            fs.fail_at(n);
            let opened = factory
                .new_kv(NAMESPACE, n as i64, Some(Encoder::Natural))
                .await;
            fs.stop_failing();
            let failed = fs.ops() - ops >= n;
            match opened {
                Ok(kv) => kv.close().await.unwrap(),
                Err(err) => {
                    assert!(failed, "{err}");
                    failures += 1;
                }
            }
            if !failed {
                break;
            }
        }
        assert!(failures > 0);

        let kv = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Natural))
            .await
            .unwrap();
        put_all(&kv, &[b"a"]).await;
        kv.close().await.unwrap();
        for n in 1.. {
            let ops = fs.ops();
            fs.fail_at(n);
            let opened = factory.new_kv(NAMESPACE, 0, None).await;
            fs.stop_failing();
            let failed = fs.ops() - ops >= n;
            match opened {
                Ok(kv) => kv.close().await.unwrap(),
                Err(err) => assert!(failed, "{err}"),
            }
            let kv = factory.new_kv(NAMESPACE, 0, None).await.unwrap();
            assert_eq!(
                get(&kv, b"a", Equal).await,
                found("a", "v-a"),
                "operation {n}"
            );
            kv.close().await.unwrap();
            if !failed {
                break;
            }
        }
    });
}

/// The memtables of the stores take nothing from the block cache: what a store
/// reads back fills it, however much the memtables of the others hold. Pebble
/// takes the room of its memtables from its cache, which Go's factory adds to
/// the cache.
#[test]
fn test_factory_mem_tables_leave_the_block_cache() {
    simulate(async |factory, _| {
        let cache_size = factory.options.cache_size_mb << 20;
        // The memtables of the two stores hold four times the size of the cache
        let value = vec![b'v'; 1024];
        let mut kvs = Vec::new();
        for shard in 0..2 {
            let kv = factory
                .new_kv(NAMESPACE, shard, Some(Encoder::Hierarchical))
                .await
                .unwrap();
            for i in 0..2 * cache_size / (100 * value.len()) {
                let mut batch = kv.write_batch();
                for j in 0..100 {
                    batch
                        .put(format!("key-{i:04}-{j:03}").as_bytes(), &value)
                        .unwrap();
                }
                batch.commit().await.unwrap();
            }
            kvs.push(kv);
        }
        assert_eq!(factory.caches.block_bytes_held(), 0);

        // Reading back what a store flushed fills the cache with its blocks
        kvs[0].flush().await.unwrap();
        let mut it = kvs[0]
            .range_scan(b"", b"", SHOW_INTERNAL_KEYS)
            .await
            .unwrap();
        while it.is_valid() {
            it.next().await.unwrap();
        }
        drop(it);
        assert!(factory.caches.block_bytes_held() > cache_size / 2);
        for kv in kvs {
            kv.close().await.unwrap();
        }
    });
}

#[test]
fn test_kv_double_open() {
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
    });
}

/// A key of a closed store is there when it opens again, after a crash too:
/// without its log, the store is durable at a flush, which closing it does.
#[test]
fn test_kv_durability() {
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
    });
}

#[test]
fn test_kv_simple() {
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
    });
}

/// The store records Go's metrics of its reads and its writes, under the
/// labels of its shard.
#[test]
fn test_kv_read_write_ops_metrics() {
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
    });
}

#[test]
fn test_kv_floor_ceiling() {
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
    });
}

/// Nothing sorts below the empty key: its floor is the empty key itself when
/// it exists, and its lower is never found.
#[test]
fn test_kv_get_empty_key() {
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
    });
}

/// The gets seek over the internal keys in both directions, onto the regular
/// keys on their other side.
#[test]
fn test_kv_get_across_internal_region_natural() {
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
    });
}

/// With the hierarchical encoding the internal keys sort last: a ceiling past
/// the regular keys finds none.
#[test]
fn test_kv_get_past_internal_region_hierarchical() {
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
    });
}

/// A floor read answers at one point in time, though a batch that puts "d"
/// and deletes "c" commits while it waits on the disk: the floor of "d" is "c"
/// before the batch, and "d" after it, never "a". Floor is one read of
/// roble's, which sees the store as it was when it started: "c". Go makes an
/// exact get, which misses "d", and then a search of "d" and the keys below
/// it, which finds "d" once the batch commits between the two.
#[test]
fn test_kv_get_floor_reads_one_point_in_time() {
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
    });
}

/// The floor of an internal key is the key itself when it exists, even without
/// the internal keys, which are left out only below it.
#[test]
fn test_kv_get_floor_of_internal_key() {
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
                for (key, opts, expected) in [
                    (FIRST, NO_INTERNAL_KEYS, Some(FIRST)),
                    (MISSING, NO_INTERNAL_KEYS, below),
                    (MISSING, SHOW_INTERNAL_KEYS, Some(FIRST)),
                ] {
                    let context = format!(
                        "{} {} {opts:?}, below: {:?}",
                        encoder.name(),
                        text(key),
                        below.map(text)
                    );
                    assert_eq!(
                        get_key(&kv, key, Floor, opts).await,
                        expected.map(text),
                        "{context}"
                    );
                }
            }
            kv.close().await.unwrap();
        }
    });
}

#[test]
fn test_kv_compacts_l0_from_two_sublevels_as_pebble() {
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
    });
}

/// The exact match of a floor read doesn't read the keys below it: "e", in
/// the memtable, is found without an operation of the filesystem, where the
/// tables of "b", and of "c" and "d", are. Go makes the table of "c" and "d"
/// unreadable.
#[test]
fn test_kv_get_floor_exact_match_does_not_read_lower_keys() {
    simulate(async |factory, fs| {
        new_kv_with_two_tables(&factory).await;
        // Opened by a factory whose caches are empty
        let cold = Factory::new(factory.env.clone(), factory.options.clone());
        let kv = cold.new_kv(NAMESPACE, 1, None).await.unwrap();
        put_all(&kv, &[b"e"]).await;
        let ops = fs.ops();
        assert_eq!(get(&kv, b"e", Floor).await, found("e", "v-e"));
        assert_eq!(fs.ops(), ops);
        kv.close().await.unwrap();
    });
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
#[test]
fn test_kv_get_past_internal_keys_reads_one_view() {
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
    });
}

/// Once its buffers have grown and the blocks it reads are in the cache, a get
/// allocates nothing, whatever it compares and whichever keys it shows (D39),
/// but when it lands on an internal key that it leaves out, with regular keys
/// on their other side: it reads again on a snapshot, and allocates what
/// making the snapshot does. Not in the Go tests.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_kv_get_allocations() {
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
                    for opts in [NO_INTERNAL_KEYS, SHOW_INTERNAL_KEYS] {
                        kv.get(key, comparison, opts, &mut buf).await.unwrap();
                        let (n, poll) =
                            allocated_bytes(|| poll_now(kv.get(key, comparison, opts, &mut buf)));
                        let context =
                            format!("{} {comparison:?} {} {opts:?}", encoder.name(), text(key));
                        assert!(matches!(poll, Poll::Ready(Ok(_))), "{context}");
                        let snapshot = opts == NO_INTERNAL_KEYS
                            && on_snapshot.contains(&(encoder, key, comparison));
                        let expected = if snapshot { made } else { 0 };
                        assert_eq!(n, expected, "{context}: bytes allocated");
                    }
                }
            }
            kv.close().await.unwrap();
        }
    });
}

/// A get fails, or finds what it finds when nothing fails, when one of the
/// operations of the filesystem fails as it reads the store: Go makes a table
/// unreadable, and the simulated filesystem fails each operation in turn. The
/// same for the batch's `find_lower`.
#[test]
fn test_kv_get_and_find_lower_read_failure() {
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
    });
}

#[test]
fn test_kv_key_range_scan() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Hierarchical).await;
        put_all(&kv, &[b"/root/a", b"/root/b", b"/root/c", b"/root/d"]).await;

        let mut it = kv
            .range_scan(b"/root/a", b"/root/c", NO_INTERNAL_KEYS)
            .await
            .unwrap();
        assert!(it.is_valid());
        assert_eq!(it.key(), b"/root/a");
        assert!(it.next().await.unwrap());
        assert!(it.is_valid());
        assert_eq!(it.key(), b"/root/b");
        assert!(!it.next().await.unwrap());
        assert!(!it.is_valid());

        // Scan with empty result
        let it = kv
            .range_scan(b"/xyz/a", b"/xyz/c", NO_INTERNAL_KEYS)
            .await
            .unwrap();
        assert!(!it.is_valid());
        kv.close().await.unwrap();
    });
}

#[test]
fn test_kv_range_scan() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Hierarchical).await;
        put_all(&kv, &[b"/root/a", b"/root/b", b"/root/c", b"/root/d"]).await;

        let mut it = kv
            .range_scan(b"/root/a", b"/root/c", NO_INTERNAL_KEYS)
            .await
            .unwrap();
        assert_eq!(
            entries_of(&mut it).await,
            ["/root/a=v-/root/a", "/root/b=v-/root/b"]
        );
        assert!(!it.is_valid());

        // Scan with empty result
        let it = kv
            .range_scan(b"/xyz/a", b"/xyz/c", NO_INTERNAL_KEYS)
            .await
            .unwrap();
        assert!(!it.is_valid());
        kv.close().await.unwrap();
    });
}

#[test]
fn test_kv_range_scan_with_slash_order() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Hierarchical).await;
        put_all(
            &kv,
            &[
                b"/a/a/a/zzzzzz",
                b"/a/b/a/a/a/a",
                b"/a/b/a/c",
                b"/a/b/a/a",
                b"/a/b/a/a/a",
                b"/a/b/a/b",
            ],
        )
        .await;

        let mut it = kv
            .range_scan(b"/a/b/a/", b"/a/b/a//", NO_INTERNAL_KEYS)
            .await
            .unwrap();
        assert_eq!(
            texts(&keys_of(&mut it).await),
            ["/a/b/a/a", "/a/b/a/b", "/a/b/a/c"]
        );
        kv.close().await.unwrap();
    });
}

/// A range scan that includes its upper bound returns the key of the bound
/// with the keys of the range, with either encoding. Its end is the smallest
/// stored key after the one of the bound, which with the hierarchical encoding
/// is not the stored key of the bound's key followed by a zero byte for a key
/// that ends in "//". An empty upper bound is the empty key.
#[test]
fn test_kv_range_scan_include_upper_bound() {
    simulate(async |factory, _| {
        for (shard, encoder) in ENCODERS.into_iter().enumerate() {
            let kv = factory
                .new_kv(NAMESPACE, shard as i64, Some(encoder))
                .await
                .unwrap();
            let mut keys: Vec<&[u8]> = vec![
                b"", b"a", b"a\x00", b"a/", b"a//", b"a//\x00", b"a//b", b"a/b", b"b", b"/", b"//",
                b"/a//",
            ];
            if encoder == Encoder::Natural {
                keys.extend([KEY_BEFORE_INTERNAL_REGION, KEY_AFTER_INTERNAL_REGION]);
            }
            put_all(&kv, &keys).await;
            put_all(&kv, &[b"__oxia/a", b"__oxia/z"]).await;
            let stored = stored_order(encoder, &keys);
            let opts = IteratorOpts {
                include_upper_bound: true,
                ..IteratorOpts::default()
            };

            for lower in &keys {
                for upper in &keys {
                    let expected: Vec<&Vec<u8>> = stored
                        .iter()
                        .filter(|key| {
                            compare(&kv, lower, key).is_le() && compare(&kv, key, upper).is_le()
                        })
                        .collect();
                    let mut it = kv.range_scan(lower, upper, opts).await.unwrap();
                    let context = format!("{} [{}, {}]", encoder.name(), text(lower), text(upper));
                    assert_eq!(
                        texts(&keys_of(&mut it).await),
                        texts(&expected),
                        "{context}"
                    );
                }
            }
            kv.close().await.unwrap();
        }
    });
}

#[test]
fn test_kv_range_scan_no_limits() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Hierarchical).await;
        put_all(&kv, &[b"/root/a", b"/root/b", b"/root/c", b"/root/d"]).await;

        // No upper bound
        let mut it = kv
            .range_scan(b"/root/b", b"", NO_INTERNAL_KEYS)
            .await
            .unwrap();
        let expected = [
            "/root/b=v-/root/b",
            "/root/c=v-/root/c",
            "/root/d=v-/root/d",
        ];
        assert_eq!(entries_of(&mut it).await, expected);

        // No lower bound
        let mut it = kv
            .range_scan(b"", b"/root/c", NO_INTERNAL_KEYS)
            .await
            .unwrap();
        assert_eq!(
            entries_of(&mut it).await,
            ["/root/a=v-/root/a", "/root/b=v-/root/b"]
        );

        // Neither
        let mut it = kv.range_scan(b"", b"", NO_INTERNAL_KEYS).await.unwrap();
        let expected = [
            "/root/a=v-/root/a",
            "/root/b=v-/root/b",
            "/root/c=v-/root/c",
            "/root/d=v-/root/d",
        ];
        assert_eq!(entries_of(&mut it).await, expected);
        kv.close().await.unwrap();
    });
}

#[test]
fn test_kv_hierarchical_scan_stop() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Hierarchical).await;
        put_all(
            &kv,
            &[
                b"/a",
                b"/b",
                b"/a/a-1",
                b"/a/a-2",
                b"/b/c",
                b"/b/c/b",
                b"/b/c/b/1",
            ],
        )
        .await;

        for (lower, upper, expected) in [
            ("/", "//", &["/a", "/b"][..]),
            ("/a/", "/a//", &["/a/a-1", "/a/a-2"]),
            ("/b/", "/b//", &["/b/c"]),
        ] {
            let mut it = kv
                .range_scan(lower.as_bytes(), upper.as_bytes(), NO_INTERNAL_KEYS)
                .await
                .unwrap();
            assert_eq!(
                texts(&keys_of(&mut it).await),
                expected,
                "[{lower}, {upper})"
            );
        }
        kv.close().await.unwrap();
    });
}

/// A scan that leaves out the internal keys still returns the regular keys
/// that sort after them, which an upper bound would leave out.
#[test]
fn test_kv_scan_skips_internal_region_but_keeps_keys_after_it() {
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
                    b"__oxia/notifications/0001",
                    b"__oxia/notifications/0002",
                    b"__oxia/session/0001",
                ],
            )
            .await;
            let mut expected = vec![text(b"a"), text(b"b")];
            if encoder == Encoder::Natural {
                // Only the natural encoding sorts regular keys around the
                // internal keys: the hierarchical one sorts these last
                put_all(
                    &kv,
                    &[KEY_BEFORE_INTERNAL_REGION, KEY_AFTER_INTERNAL_REGION],
                )
                .await;
                expected.extend([
                    text(KEY_BEFORE_INTERNAL_REGION),
                    text(KEY_AFTER_INTERNAL_REGION),
                ]);
            }
            assert_eq!(
                texts(&scan_all_keys(&kv, NO_INTERNAL_KEYS).await),
                expected,
                "{}",
                encoder.name()
            );

            // With the internal keys, every key
            let all = texts(&scan_all_keys(&kv, SHOW_INTERNAL_KEYS).await);
            for key in [
                "__oxia/notifications/0001".to_owned(),
                "__oxia/session/0001".to_owned(),
            ]
            .iter()
            .chain(&expected)
            {
                assert!(all.contains(key), "{} {key}", encoder.name());
            }
            kv.close().await.unwrap();
        }
    });
}

#[test]
fn test_kv_key_range_scan_reverse() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Hierarchical).await;
        put_all(&kv, &[b"/root/a", b"/root/b", b"/root/c", b"/root/d"]).await;

        let mut it = kv
            .key_range_scan_reverse(b"/root/a", b"/root/c", NO_INTERNAL_KEYS)
            .await
            .unwrap();
        assert!(it.is_valid());
        assert_eq!(it.key(), b"/root/b");
        assert!(it.prev().await.unwrap());
        assert!(it.is_valid());
        assert_eq!(it.key(), b"/root/a");
        assert!(!it.prev().await.unwrap());
        assert!(!it.is_valid());

        // Scan with empty result
        let it = kv
            .key_range_scan_reverse(b"/xyz/a", b"/xyz/c", NO_INTERNAL_KEYS)
            .await
            .unwrap();
        assert!(!it.is_valid());
        kv.close().await.unwrap();
    });
}

#[test]
fn test_kv_reverse_range_scan_no_limits() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Hierarchical).await;
        put_all(&kv, &[b"/root/a", b"/root/b", b"/root/c", b"/root/d"]).await;

        for (lower, upper, expected) in [
            // No upper bound
            ("/root/b", "", &["/root/d", "/root/c", "/root/b"][..]),
            // No lower bound
            ("", "/root/c", &["/root/b", "/root/a"]),
            // Neither
            ("", "", &["/root/d", "/root/c", "/root/b", "/root/a"]),
        ] {
            let mut it = kv
                .key_range_scan_reverse(lower.as_bytes(), upper.as_bytes(), NO_INTERNAL_KEYS)
                .await
                .unwrap();
            assert_eq!(
                texts(&keys_back(&mut it).await),
                expected,
                "[{lower}, {upper})"
            );
        }
        kv.close().await.unwrap();
    });
}

#[test]
fn test_kv_reverse_iterator_value() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        let mut batch = kv.write_batch();
        batch.put(b"a", b"value-a").unwrap();
        batch.put(b"b", b"value-b").unwrap();
        batch.commit().await.unwrap();

        let mut it = kv
            .key_range_scan_reverse(b"a", b"c", NO_INTERNAL_KEYS)
            .await
            .unwrap();
        let mut values = Vec::new();
        while it.is_valid() {
            values.push(text(it.value()));
            it.prev().await.unwrap();
        }
        assert_eq!(values, ["value-b", "value-a"]);
        kv.close().await.unwrap();
    });
}

/// The hierarchical encoding keeps the keys with a prefix in one range for
/// each level, with other keys between the ranges: here, the entries of the
/// neighbouring indexes and other internal keys. However it is positioned and
/// moved, the iterator returns the keys with the prefix that sort before its
/// end, and only them, in the order of the store.
#[test]
fn test_kv_key_prefix_iterator() {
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
    });
}

#[test]
fn test_kv_key_prefix_iterator_seeks_over_other_keys() {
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
            let cold = Factory::new(factory.env.clone(), factory.options.clone());
            cold.new_kv(NAMESPACE, 1, None).await.unwrap()
        };

        let kv = open().await;
        let mut it = kv
            .range_scan(first.as_bytes(), b"", SHOW_INTERNAL_KEYS)
            .await
            .unwrap();
        assert!(it.seek_ge(first.as_bytes()).await.unwrap());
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
    });
}

/// A lookup reads any key of the store as it was when the iterator was made,
/// in the tables as in the memtable: the writes since don't show.
#[test]
fn test_kv_prefix_iterator_lookup_reads_at_iterator_view() {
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
    });
}

/// Once its buffers have grown and the blocks it reads are in the cache, a
/// lookup allocates nothing, whether it finds the key or not, in the tables
/// and in the memtable, with writes since the iterator was made (D39). Not in
/// the Go tests.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_kv_prefix_iterator_lookup_allocations() {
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
    });
}

/// A seek visits the regular keys from the one that the comparison finds,
/// moving away from the key: forward for Ceiling and Higher, and back for
/// Floor and Lower. Where Go returns `ErrDBKeyNotFound`, for Lower than the
/// empty key, the iterator is on no key.
#[test]
fn test_kv_seek() {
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
    });
}

#[test]
fn test_kv_seek_rejects_unknown_comparison() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        let err = kv.seek(b"a", Equal).await.unwrap_err();
        assert_eq!(err.to_string(), "unsupported comparison type: Equal");
        kv.close().await.unwrap();
    });
}

/// A scan that stops returns the stored key to start the next one from, which
/// keeps the position of the last key visited when its decoded key doesn't, and
/// none after the last key.
#[test]
fn test_kv_scan() {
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
    });
}

/// A scan fails, or visits what it visits when nothing fails, when one of the
/// operations of the filesystem fails as it reads the store: whether it visits
/// all the keys, or stops at the first one and looks for the next.
#[test]
fn test_kv_scan_read_failure() {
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
    });
}

/// The iterators fail, or return what they return when nothing fails, when
/// one of the operations of the filesystem fails as they read the store. Not
/// in the Go tests, where an iterator keeps its error.
#[test]
fn test_kv_iterator_read_failures() {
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
    });
}

/// Once its buffers have grown and the blocks it reads are in the cache, an
/// iterator allocates nothing to seek or to step to a key of its range, over
/// the internal keys that it hides too (D39). Not in the Go tests.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_key_iter_allocations() {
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
            let last = &keys[keys.len() - 1];

            let mut it = kv.range_scan(b"", b"", NO_INTERNAL_KEYS).await.unwrap();
            // The first two rounds grow the buffers: roble's scan passes its
            // own from one key to another, and a buffer can meet the longest
            // key only in the second round
            for round in 0..3 {
                let mut moves = vec![allocated_bytes(|| poll_now(it.seek_ge(&keys[0])))];
                for _ in 1..keys.len() {
                    moves.push(allocated_bytes(|| poll_now(it.next())));
                }
                for _ in 1..keys.len() {
                    moves.push(allocated_bytes(|| poll_now(it.prev())));
                }
                moves.push(allocated_bytes(|| poll_now(it.seek_lt(last))));
                for (i, (n, poll)) in moves.into_iter().enumerate() {
                    let context = format!("{} round {round} move {i}", encoder.name());
                    assert!(matches!(poll, Poll::Ready(Ok(true))), "{context}");
                    assert!(round < 2 || n == 0, "{context}: {n} bytes allocated");
                }
            }
            drop(it);
            kv.close().await.unwrap();
        }
    });
}

#[test]
fn test_kv_compare_keys() {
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
    });
}

/// A store opened without a key encoding keeps the one it has, and is
/// hierarchical when it is new.
#[test]
fn test_kv_key_sorting() {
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
    });
}

/// The hierarchical encoding sorts the keys of the dataset as Go's comparer
/// does. From `TestCompareWithDataset`, without the comparer, which Rust
/// doesn't have.
#[test]
fn test_compare_with_dataset() {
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
    });
}

/// The store closes, and opens again, when the flush before it fails.
#[test]
fn test_kv_close_closes_db_when_flush_fails() {
    simulate(async |factory, fs| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        put_all(&kv, &[b"a"]).await;
        fs.fail_at(1);
        let err = kv.close().await.unwrap_err();
        assert!(err.to_string().contains("simulated failure"), "{err}");
        fs.stop_failing();

        let kv = new_kv(&factory, Encoder::Natural).await;
        kv.close().await.unwrap();
    });
}

/// Deleting a store removes its files, the marker of its encoding too, and
/// leaves its directory, empty: a store opens there with any encoding, and
/// without keys. Not in the Go tests.
#[test]
fn test_kv_delete() {
    simulate(async |factory, fs| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        put_all(&kv, &[b"a"]).await;
        kv.flush().await.unwrap();
        assert!(kv.disk_usage().await.unwrap() > 0);
        kv.delete().await.unwrap();
        let dir = factory.database_dir(NAMESPACE, 1);
        assert!(fs.list(&dir).await.unwrap().is_empty());

        let kv = factory.new_kv(NAMESPACE, 1, None).await.unwrap();
        assert_eq!(kv.encoder(), Encoder::Hierarchical);
        assert_eq!(get(&kv, b"a", Equal).await, None);
        kv.close().await.unwrap();
    });
}

/// A snapshot of a store replaces the store of another, as Go's
/// `TestPebbleSnapshot_Loader`, with the files of a closed store for the
/// checkpoint: test_kv_snapshot_installs_through_the_loader takes them with
/// a snapshot.
#[test]
fn test_snapshot_loader() {
    simulate(async |factory, fs| {
        let chunks = snapshot_files(&factory, &fs, 100).await;
        let kv = new_kv(&factory, Encoder::Natural).await;
        put_all(&kv, &[b"my-key-2"]).await;
        kv.close().await.unwrap();

        let mut loader = factory.new_snapshot_loader(NAMESPACE, 1).await.unwrap();
        for (name, content) in &chunks {
            loader.add_chunk(name, 0, 1, content).await.unwrap();
        }
        loader.complete().await.unwrap();
        let debug = format!("{loader:?}");
        assert!(
            debug.ends_with("writing: false, complete: true }"),
            "{debug}"
        );
        loader.close().await.unwrap();

        let kv = factory.new_kv(NAMESPACE, 1, None).await.unwrap();
        assert_eq!(kv.encoder(), Encoder::Natural);
        assert_keys(&kv, 100).await;
        let mut buf = GetBuf::new();
        let found = kv
            .get(b"my-key-2", Equal, IteratorOpts::NO_INTERNAL_KEYS, &mut buf)
            .await
            .unwrap();
        assert!(!found);
        kv.close().await.unwrap();
    });
}

/// The installed store survives a crash, which loses what wasn't synced, as
/// Go's `TestPebbleSnapshotLoader_SurvivesMachineCrash`.
#[test]
fn test_snapshot_loader_survives_machine_crash() {
    for open_before_crash in [false, true] {
        simulate(async |factory, fs| {
            let chunks = snapshot_files(&factory, &fs, 100).await;
            new_kv(&factory, Encoder::Natural)
                .await
                .close()
                .await
                .unwrap();
            let mut loader = factory.new_snapshot_loader(NAMESPACE, 1).await.unwrap();
            for (name, content) in &chunks {
                let half = content.len() / 2;
                loader
                    .add_chunk(name, 0, 2, &content[..half])
                    .await
                    .unwrap();
                loader
                    .add_chunk(name, 1, 2, &content[half..])
                    .await
                    .unwrap();
            }
            loader.complete().await.unwrap();
            loader.close().await.unwrap();
            if open_before_crash {
                let kv = factory.new_kv(NAMESPACE, 1, None).await.unwrap();
                kv.close().await.unwrap();
            }
            fs.crash();

            let kv = factory.new_kv(NAMESPACE, 1, None).await.unwrap();
            assert_eq!(kv.encoder(), Encoder::Natural);
            assert_keys(&kv, 100).await;
            kv.close().await.unwrap();
        });
    }
}

/// As Go's `TestPebbleSnapshotLoader_RejectsPathTraversal`.
#[test]
fn test_snapshot_loader_rejects_path_traversal() {
    simulate(async |factory, _| {
        let mut loader = factory.new_snapshot_loader(NAMESPACE, 1).await.unwrap();
        for name in [
            "",
            ".",
            "..",
            "../escape",
            "sub/dir/file",
            "./MANIFEST-000001",
            "/abs",
            "a/",
        ] {
            let err = loader.add_chunk(name, 0, 1, b"payload").await.unwrap_err();
            assert!(
                matches!(err, DbError::InvalidSnapshotFile { .. }),
                "{name}: {err}"
            );
        }
        let err = loader.add_chunk("..", 0, 1, b"payload").await.unwrap_err();
        assert_eq!(err.to_string(), "invalid snapshot chunk file name: \"..\"");
        loader
            .add_chunk("oxia-key-encoding-format", 0, 1, b"payload")
            .await
            .unwrap();
        loader.close().await.unwrap();
    });
}

/// As Go's `TestPebbleFactoryNewSnapshotLoaderRejectsEmptyNamespace`.
#[test]
fn test_factory_new_snapshot_loader_rejects_empty_namespace() {
    simulate(async |factory, _| {
        let err = factory.new_snapshot_loader("", 1).await.unwrap_err();
        assert!(
            err.to_string().contains("namespace must not be empty"),
            "{err}"
        );
    });
}

/// As Go's `TestPebbleSnapshotLoaderAddChunkRejectsUnfinishedFile`, and a
/// chunk of no file, where Go would dereference a nil file.
#[test]
fn test_snapshot_loader_add_chunk_rejects_unfinished_file() {
    simulate(async |factory, _| {
        let mut loader = factory.new_snapshot_loader(NAMESPACE, 1).await.unwrap();
        let err = loader.add_chunk("b", 1, 2, b"other").await.unwrap_err();
        assert_eq!(err.to_string(), "Inconsistent snapshot: chunk of no file");
        loader.add_chunk("a", 0, 2, b"first").await.unwrap();
        let err = loader.add_chunk("b", 0, 1, b"other").await.unwrap_err();
        assert!(
            err.to_string().contains("previous file not finished"),
            "{err}"
        );
        loader.close().await.unwrap();
    });
}

/// As Go's `TestPebbleSnapshotLoaderFailsOnFilesystemErrors`: each operation
/// of the filesystem that fails fails the step of the loader that runs it.
#[test]
fn test_snapshot_loader_fails_on_filesystem_errors() {
    // The list and the mkdir of the creation, the create, the write and the
    // sync of the chunk, the syncs of the two directories
    for n in 1..=7 {
        simulate(async |factory, fs| {
            fs.fail_at(n);
            let mut loader = match factory.new_snapshot_loader(NAMESPACE, 1).await {
                Ok(loader) => loader,
                Err(err) => {
                    assert!(n <= 2, "{n}: {err}");
                    return;
                }
            };
            let failed = match loader.add_chunk("a", 0, 1, b"content").await {
                Err(_) => true,
                Ok(()) => loader.complete().await.is_err(),
            };
            assert!(failed, "{n}");
            fs.stop_failing();
            loader.close().await.unwrap();
            assert!(
                fs.list(&factory.database_dir(NAMESPACE, 1))
                    .await
                    .unwrap()
                    .is_empty()
            );
        });
    }
    // The removal of a file of the store
    simulate(async |factory, fs| {
        new_kv(&factory, Encoder::Natural)
            .await
            .close()
            .await
            .unwrap();
        fs.fail_at(2);
        factory.new_snapshot_loader(NAMESPACE, 1).await.unwrap_err();
    });
}

/// The removal of a store that doesn't exist on a real filesystem, whose list
/// fails, and the failure of a list.
#[test]
fn test_snapshot_loader_on_files() {
    let dir = std::env::temp_dir().join(format!("oxia-snapshot-loader-{}", std::process::id()));
    Runtime::block_on_compio(async |runtime| {
        let options = FactoryOptions {
            data_dir: dir.clone(),
            cache_size_mb: 1,
            use_wal: false,
            sync_data: false,
        };
        let factory = Factory::new(StoreEnv::new(FileFs, runtime), options);
        let mut loader = factory.new_snapshot_loader(NAMESPACE, 1).await.unwrap();
        loader.add_chunk("a", 0, 2, b"first").await.unwrap();
        loader.close().await.unwrap();
        std::fs::write(dir.join(NAMESPACE).join("shard-2"), b"a file").unwrap();
        factory.new_snapshot_loader(NAMESPACE, 2).await.unwrap_err();
    })
    .unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// As Go's `TestPebbleSnapshot`: the chunks of a snapshot, written into the
/// directory of another store, make a store that holds the keys, and closing
/// the snapshot removes its files.
#[test]
fn test_kv_snapshot() {
    simulate(async |factory, fs| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        put_keys(&kv, 100).await;
        let mut snapshot = kv.snapshot().await.unwrap();
        assert_eq!(
            snapshot.base_path(),
            Path::new("data/snapshots/shard-1/snapshot-1")
        );

        let copy = Factory::new(
            StoreEnv::new(fs.clone(), factory.env.runtime.clone()),
            FactoryOptions {
                data_dir: PathBuf::from("copy"),
                ..factory.options.clone()
            },
        );
        let copy_dir = copy.database_dir(NAMESPACE, 1);
        let mut offsets = std::collections::HashMap::new();
        for chunk in read_snapshot(&mut snapshot).await {
            let path = copy_dir.join(chunk.name());
            let disk = match offsets.get(chunk.name()) {
                None => fs.create(&path).await.unwrap(),
                Some(_) => fs.open(&path, roble::Access::ReadWrite).await.unwrap(),
            };
            let offset = offsets.entry(chunk.name().to_owned()).or_insert(0u64);
            let (written, _) = disk
                .write(WriteBuf::new(chunk.content().to_vec()), *offset, ())
                .await;
            written.unwrap();
            *offset += chunk.content().len() as u64;
            disk.close().await.unwrap();
        }
        let path = snapshot.base_path().to_owned();
        assert!(!fs.list(&path).await.unwrap().is_empty());
        snapshot.close().await.unwrap();
        assert!(fs.list(&path).await.unwrap().is_empty());
        kv.close().await.unwrap();

        let kv = copy.new_kv(NAMESPACE, 1, None).await.unwrap();
        assert_eq!(kv.encoder(), Encoder::Natural);
        assert_keys(&kv, 100).await;
        kv.close().await.unwrap();
    });
}

/// A snapshot, installed by a loader, replaces the store of another shard, as
/// the snapshot of a leader replaces the store of a follower: the part of
/// Go's `TestPebbleSnapshot_Loader` that takes the snapshot of a store.
#[test]
fn test_kv_snapshot_installs_through_the_loader() {
    simulate(async |factory, _| {
        let kv = factory
            .new_kv(NAMESPACE, 2, Some(Encoder::Hierarchical))
            .await
            .unwrap();
        put_keys(&kv, 100).await;
        let mut snapshot = kv.snapshot().await.unwrap();
        let mut loader = factory.new_snapshot_loader(NAMESPACE, 1).await.unwrap();
        for chunk in read_snapshot(&mut snapshot).await {
            loader
                .add_chunk(
                    chunk.name(),
                    chunk.index(),
                    chunk.total_count(),
                    chunk.content(),
                )
                .await
                .unwrap();
        }
        loader.complete().await.unwrap();
        loader.close().await.unwrap();
        snapshot.close().await.unwrap();
        kv.close().await.unwrap();

        let kv = factory.new_kv(NAMESPACE, 1, None).await.unwrap();
        assert_eq!(kv.encoder(), Encoder::Hierarchical);
        assert_keys(&kv, 100).await;
        kv.close().await.unwrap();
    });
}

/// As Go's `TestPebbleSnapshotPathsStayUniqueAcrossReopen`.
#[test]
fn test_kv_snapshot_paths_stay_unique_across_reopen() {
    simulate(async |factory, fs| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        let held = kv.snapshot().await.unwrap();
        kv.close().await.unwrap();

        let kv = new_kv(&factory, Encoder::Natural).await;
        let next = kv.snapshot().await.unwrap();
        assert_ne!(held.base_path(), next.base_path());
        assert!(!fs.list(held.base_path()).await.unwrap().is_empty());

        next.close().await.unwrap();
        held.close().await.unwrap();
        kv.close().await.unwrap();
    });
}

/// As Go's `TestPebbleDatabaseGenerationCountsReplacementsAndDeletions`.
#[test]
fn test_database_generation_counts_replacements_and_deletions() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        assert_eq!(factory.database_generation(NAMESPACE, 1), 0);
        kv.close().await.unwrap();

        let loader = factory.new_snapshot_loader(NAMESPACE, 1).await.unwrap();
        assert_eq!(
            factory.database_generation(NAMESPACE, 1),
            1,
            "a snapshot loader replaces the database from its creation"
        );
        assert_eq!(
            factory.database_generation(NAMESPACE, 2),
            0,
            "other shards are not affected"
        );
        loader.close().await.unwrap();

        let kv = new_kv(&factory, Encoder::Natural).await;
        assert_eq!(
            factory.database_generation(NAMESPACE, 1),
            1,
            "reopening keeps the database"
        );
        kv.delete().await.unwrap();
        assert_eq!(factory.database_generation(NAMESPACE, 1), 2);
    });
}

/// As Go's `TestPebbleCleanupSnapshots` and the part of
/// `TestNewPebbleKVFactoryUsesDefaultOptions` that removes the snapshots: the
/// snapshots that a previous run left behind are removed at startup, and
/// there are none to remove on the first.
#[test]
fn test_cleanup_snapshots() {
    let dir = std::env::temp_dir().join(format!("oxia-cleanup-snapshots-{}", std::process::id()));
    let snapshots = dir.join("snapshots");
    std::fs::create_dir_all(snapshots.join("shard-1").join("snapshot-1")).unwrap();
    std::fs::write(snapshots.join("shard-1").join("snapshot-1").join("a"), b"a").unwrap();

    let cleanup = || Runtime::block_on_compio(|_| cleanup_snapshots(&FileFs, &dir)).unwrap();
    cleanup().unwrap();
    assert!(
        !snapshots
            .join("shard-1")
            .join("snapshot-1")
            .join("a")
            .exists()
    );
    cleanup().unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// As Go's `TestNewPebbleKVFactoryFailsWhenSnapshotsCannotBeRemoved`.
#[test]
fn test_cleanup_snapshots_fails_when_snapshots_cannot_be_removed() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!(
        "oxia-cleanup-snapshots-denied-{}",
        std::process::id()
    ));
    let shard = dir.join("snapshots").join("shard-1");
    std::fs::create_dir_all(&shard).unwrap();
    std::fs::write(shard.join("file"), b"").unwrap();
    std::fs::set_permissions(&shard, std::fs::Permissions::from_mode(0o500)).unwrap();

    let removed = Runtime::block_on_compio(|_| cleanup_snapshots(&FileFs, &dir)).unwrap();
    std::fs::set_permissions(&shard, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
    if rustix::process::geteuid().is_root() {
        return;
    }
    let Err(roble::Error::Io(error)) = removed else {
        panic!("{removed:?}");
    };
    assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
}

#[test]
fn test_kv_get_within_batch() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Hierarchical).await;
        let mut batch = kv.write_batch();
        batch.put(b"a", b"0").unwrap();
        batch.put(b"b", b"1").unwrap();
        batch.put(b"c", b"2").unwrap();
        assert_eq!(batch.get(b"a").await.unwrap(), Some(b"0".to_vec()));
        assert_eq!(batch.get(b"non-existent").await.unwrap(), None);
        batch.commit().await.unwrap();

        let mut batch = kv.write_batch();
        assert_eq!(batch.get(b"a").await.unwrap(), Some(b"0".to_vec()));
        batch.put(b"a", b"00").unwrap();
        assert_eq!(batch.get(b"a").await.unwrap(), Some(b"00".to_vec()));
        batch.delete(b"a").unwrap();
        assert_eq!(batch.get(b"a").await.unwrap(), None);
        drop(batch);
        kv.close().await.unwrap();
    });
}

/// A batch reads the range deletions it holds.
#[test]
fn test_kv_batch_get_after_delete_range() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        let mut batch = kv.write_batch();
        for key in [b"a", b"b", b"c"] {
            batch.put(key, key).unwrap();
        }
        batch.commit().await.unwrap();

        let mut batch = kv.write_batch();
        for key in [b"a", b"b"] {
            assert_eq!(batch.get(key).await.unwrap(), Some(key.to_vec()));
        }
        batch.delete_range(b"b", b"c").unwrap();
        assert_eq!(batch.get(b"b").await.unwrap(), None);
        assert_eq!(batch.get(b"c").await.unwrap(), Some(b"c".to_vec()));
        batch.put(b"b", b"bb").unwrap();
        assert_eq!(batch.get(b"b").await.unwrap(), Some(b"bb".to_vec()));
        drop(batch);
        kv.close().await.unwrap();
    });
}

/// A message encoded into the batch with `put_with` reads back as its
/// encoding, from the batch and after the commit.
#[test]
fn test_kv_put_marshalable_within_batch() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Hierarchical).await;
        let mut entry = StorageEntry {
            value: b"payload".to_vec(),
            version_id: 7,
            modifications_count: 3,
            creation_timestamp: 100,
            modification_timestamp: 200,
            session_id: Some(42),
            ..StorageEntry::default()
        };

        let mut batch = kv.write_batch();
        put_message(&mut batch, b"a", &entry);
        assert_eq!(batch.get(b"a").await.unwrap(), Some(entry.encode_to_vec()));

        // Overwritten in the same batch
        entry.version_id = 8;
        put_message(&mut batch, b"a", &entry);
        assert_eq!(batch.get(b"a").await.unwrap(), Some(entry.encode_to_vec()));
        batch.commit().await.unwrap();

        let mut buf = GetBuf::new();
        assert!(
            kv.get(b"a", Equal, NO_INTERNAL_KEYS, &mut buf)
                .await
                .unwrap()
        );
        assert_eq!(
            (buf.key(), buf.value()),
            (b"a".as_slice(), entry.encode_to_vec().as_slice())
        );
        kv.close().await.unwrap();
    });
}

/// A batch's get fails, or finds what it finds when nothing fails, when one of
/// the operations of the filesystem fails as it reads the store.
#[test]
fn test_kv_batch_get_read_failure() {
    simulate(async |factory, fs| {
        new_kv_with_two_tables(&factory).await;
        assert_read_failures(&factory, &fs, async |kv: &Kv<SimFs>| {
            let mut batch = kv.write_batch();
            Ok((batch.get(b"c").await?, batch.get(b"d").await?))
        })
        .await;
    });
}

#[test]
fn test_kv_range_scan_in_batch() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Hierarchical).await;
        put_all(&kv, &[b"/root/a"]).await;

        let mut batch = kv.write_batch();
        batch.put(b"/root/b", b"b").unwrap();
        batch.put(b"/root/c", b"c").unwrap();
        let mut it = batch.range_scan(b"/root/a", b"/root/c").await.unwrap();
        assert_eq!(texts(&keys_of(&mut it).await), ["/root/a", "/root/b"]);

        batch.put(b"/root/d", b"d").unwrap();
        batch.delete(b"/root/a").unwrap();
        let mut it = batch.range_scan(b"/root/a", b"/root/c").await.unwrap();
        assert_eq!(texts(&keys_of(&mut it).await), ["/root/b"]);
        batch.commit().await.unwrap();

        // Scan with empty result
        let it = kv
            .range_scan(b"/xyz/a", b"/xyz/c", NO_INTERNAL_KEYS)
            .await
            .unwrap();
        assert!(!it.is_valid());
        kv.close().await.unwrap();
    });
}

/// A batch's scan of an inverted range is empty, and an upper bound that
/// encodes to the empty key leaves the range open. Go also tells apart the
/// empty strings with a data pointer and without, which Rust doesn't have.
#[test]
fn test_kv_batch_range_scan_bounds() {
    simulate(async |factory, _| {
        let cases: [(&str, Encoder, &str, &str, &[&str]); 5] = [
            ("natural inverted", Encoder::Natural, "c", "a", &[]),
            (
                "hierarchical inverted",
                Encoder::Hierarchical,
                "c",
                "a",
                &[],
            ),
            // "/a/b" has more separators, so it sorts after "/b"
            (
                "hierarchical inverted levels",
                Encoder::Hierarchical,
                "/a/b",
                "/b",
                &[],
            ),
            ("natural empty end", Encoder::Natural, "b", "", &["b", "c"]),
            // The empty key sorts first with the hierarchical encoding
            (
                "hierarchical empty end",
                Encoder::Hierarchical,
                "b",
                "",
                &[],
            ),
        ];
        for (shard, (name, encoder, lower, upper, expected)) in cases.into_iter().enumerate() {
            let kv = factory
                .new_kv(NAMESPACE, shard as i64, Some(encoder))
                .await
                .unwrap();
            let mut batch = kv.write_batch();
            for key in ["a", "b", "c", "/a/b", "/b"] {
                batch.put(key.as_bytes(), key.as_bytes()).unwrap();
            }
            let mut it = batch
                .range_scan(lower.as_bytes(), upper.as_bytes())
                .await
                .unwrap();
            assert_eq!(texts(&keys_of(&mut it).await), expected, "{name}");
            drop(batch);
            kv.close().await.unwrap();
        }
    });
}

#[test]
fn test_kv_delete_range_in_batch() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Hierarchical).await;
        let mut batch = kv.write_batch();
        for key in [
            "/a/a/a/zzzzzz",
            "/a/b/a/a/a/a",
            "/a/b/a/c",
            "/a/b/a/a",
            "/a/b/a/a/a",
            "/a/b/a/b",
        ] {
            batch.put(key.as_bytes(), key.as_bytes()).unwrap();
        }
        batch.delete_range(b"/a/b/a/", b"/a/b/a//").unwrap();
        batch.commit().await.unwrap();

        assert_eq!(get(&kv, b"/a/b/a/a", Equal).await, None);
        assert_eq!(
            get(&kv, b"/a/a/a/zzzzzz", Equal).await,
            found("/a/a/a/zzzzzz", "/a/a/a/zzzzzz")
        );
        kv.close().await.unwrap();
    });
}

#[test]
fn test_kv_find_lower_in_batch() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        put_all(&kv, &[b"a"]).await;

        let mut batch = kv.write_batch();
        batch.put(b"b", b"b").unwrap();
        batch.put(b"c", b"c").unwrap();
        for (key, expected) in [
            ("a", None),
            ("b", Some("a")),
            ("c", Some("b")),
            ("d", Some("c")),
            ("z", Some("c")),
        ] {
            let lower = batch.find_lower(key.as_bytes()).await.unwrap();
            assert_eq!(
                lower.as_deref().map(text),
                expected.map(str::to_owned),
                "{key}"
            );
        }
        drop(batch);
        kv.close().await.unwrap();
    });
}

/// The kinds of keys that a range can hold are decided from its bounds alone,
/// read as the batch's range scan reads them.
#[test]
fn test_kv_batch_range_overlaps() {
    let cases: [(&[u8], &[u8], &str, &str); 13] = [
        (b"a", b"b", "regular", "regular"),
        (b"a/b", b"a/c", "regular", "regular"),
        (b"b", b"a", "none", "none"),
        (b"a", b"__oxia/zzz", "both", "both"),
        (b"__oxia/zzz", b"a", "none", "none"),
        // Every internal key sorts at or after their prefix
        (b"a", b"__oxia/", "regular", "regular"),
        (b"a", b"__oxia/a", "both", "both"),
        (
            b"__oxia/notifications/",
            b"__oxia/notifications//",
            "internal",
            "internal",
        ),
        (
            b"__oxia/notifications/",
            b"__oxia/notifications/~",
            "internal",
            "internal",
        ),
        // An empty end is no bound with the natural encoding, and the smallest
        // key with the hierarchical one
        (b"a", b"", "both", "none"),
        (b"__oxia/notifications/", b"", "both", "none"),
        // Only the natural encoding sorts regular keys around the internal keys
        (
            KEY_BEFORE_INTERNAL_REGION,
            KEY_AFTER_INTERNAL_REGION,
            "both",
            "regular",
        ),
        (
            KEY_AFTER_INTERNAL_REGION,
            b"\xff\xffzz",
            "regular",
            "regular",
        ),
    ];
    simulate(async |factory, _| {
        for (shard, encoder) in ENCODERS.into_iter().enumerate() {
            let kv = factory
                .new_kv(NAMESPACE, shard as i64, Some(encoder))
                .await
                .unwrap();
            let mut batch = kv.write_batch();
            for (lower, upper, natural, hierarchical) in cases {
                let expected = if encoder == Encoder::Natural {
                    natural
                } else {
                    hierarchical
                };
                let kinds = match batch.range_overlaps(lower, upper) {
                    (true, true) => "both",
                    (true, false) => "internal",
                    (false, true) => "regular",
                    (false, false) => "none",
                };
                assert_eq!(
                    kinds,
                    expected,
                    "{} {} {}",
                    encoder.name(),
                    text(lower),
                    text(upper)
                );
            }
            drop(batch);
            kv.close().await.unwrap();
        }
    });
}

#[test]
fn test_kv_batch_checksum() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        let mut batch1 = kv.write_batch();
        batch1.put(b"key1", b"value1").unwrap();
        let mut batch2 = kv.write_batch();
        batch2.put(b"key1", b"value1").unwrap();

        // The same writes, the same checksum
        let checksum1 = batch1.checksum(Checksum(0));
        assert_eq!(batch2.checksum(Checksum(0)), checksum1);

        // Other writes, another checksum
        let mut batch3 = kv.write_batch();
        batch3.put(b"key1", b"value2").unwrap();
        assert_ne!(batch3.checksum(Checksum(0)), checksum1);

        // More writes, another checksum
        batch1.put(b"key2", b"value2").unwrap();
        assert_ne!(batch1.checksum(Checksum(0)), checksum1);

        // Another initial checksum, another checksum
        assert_ne!(batch2.checksum(Checksum(100)), checksum1);
        drop((batch1, batch2, batch3));
        kv.close().await.unwrap();
    });
}

/// The checksums of a sequence of batches, each chained to the one before,
/// are the same for the same writes, committed or not.
#[test]
fn test_kv_batch_checksum_chaining() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        let mut chains = Vec::new();
        for commit in [true, false] {
            let mut checksum = Checksum(0);
            for (key, value) in [(b"a", b"1"), (b"b", b"2")] {
                let mut batch = kv.write_batch();
                batch.put(key, value).unwrap();
                checksum = batch.checksum(checksum);
                if commit {
                    batch.commit().await.unwrap();
                }
            }
            chains.push(checksum);
        }
        assert_eq!(chains[0], chains[1]);
        kv.close().await.unwrap();
    });
}

/// The batches that the Go database commits, written again with the batch's
/// methods from the keys they decode to, have the same size and checksum, and
/// commit. Not in the Go tests.
#[test]
fn test_write_batch_go_batches() {
    simulate(async |factory, _| {
        let mut shard = 0;
        for encoder in [Encoder::Hierarchical, Encoder::Natural] {
            for features in GO_BATCH_FEATURES {
                let name = format!("{features}-{}.batches", encoder.name());
                let kv = factory
                    .new_kv(NAMESPACE, shard, Some(encoder))
                    .await
                    .unwrap();
                shard += 1;
                let mut checksum = Checksum(0);
                for (line, (_, go_batch)) in go_batches(&name).iter().enumerate() {
                    let context = format!("{name}, line {}", line + 1);
                    let mut batch = kv.write_batch();
                    let mut count = 0;
                    for record in Batch::read(go_batch).unwrap() {
                        let record = record.unwrap();
                        let key = decode_key(encoder, record.key);
                        match (record.kind, record.value) {
                            (Kind::Set, Some(value)) => batch
                                .put_with(&key, value.len(), |buf| buf.copy_from_slice(value))
                                .unwrap(),
                            (Kind::Delete, None) => batch.delete(&key).unwrap(),
                            (Kind::RangeDelete, Some(end)) => {
                                batch.delete_range(&key, &decode_key(encoder, end)).unwrap();
                            }
                            (kind, _) => panic!("{context}: a {} record", kind.name()),
                        }
                        count += 1;
                    }
                    assert_eq!(
                        (batch.count(), batch.size()),
                        (count, go_batch.len()),
                        "{context}"
                    );
                    assert_eq!(
                        batch.checksum(checksum),
                        checksum.update(go_batch),
                        "{context}"
                    );
                    checksum = batch.checksum(checksum);
                    batch.commit().await.unwrap();
                }
                kv.close().await.unwrap();
            }
        }
    });
}

/// Runs `test` in a simulation, with a factory of stores on a simulated
/// filesystem, with the options of Go's `NewFactoryOptionsForTest`.
pub(in crate::db::kvstore) fn simulate<T>(test: impl AsyncFnOnce(Factory<SimFs>, SimFs) -> T) -> T {
    let simulation = Simulation::new(1);
    let fs = SimFs::new();
    let options = FactoryOptions {
        data_dir: PathBuf::from("data"),
        cache_size_mb: 1,
        use_wal: false,
        sync_data: false,
    };
    let factory = Factory::new(StoreEnv::new(fs.clone(), simulation.runtime()), options);
    crate::tests::logged(|| simulation.block_on(test(factory, fs)))
}

/// The store of shard 1, with `encoder`.
pub(in crate::db::kvstore) async fn new_kv(
    factory: &Factory<SimFs>,
    encoder: Encoder,
) -> Kv<SimFs> {
    factory.new_kv(NAMESPACE, 1, Some(encoder)).await.unwrap()
}

/// Puts each key with the value "v-" followed by the key, in one batch.
pub(in crate::db::kvstore) async fn put_all(kv: &Kv<SimFs>, keys: &[&[u8]]) {
    let mut batch = kv.write_batch();
    for key in keys {
        batch.put(key, &[b"v-", *key].concat()).unwrap();
    }
    batch.commit().await.unwrap();
}

/// The files of a closed store of `count` keys, with the natural encoding, as
/// the chunks of a snapshot name them.
async fn snapshot_files(
    factory: &Factory<SimFs>,
    fs: &SimFs,
    count: usize,
) -> Vec<(String, Vec<u8>)> {
    let kv = factory
        .new_kv(NAMESPACE, 99, Some(Encoder::Natural))
        .await
        .unwrap();
    let keys: Vec<_> = (0..count).map(|i| format!("key-{i}")).collect();
    let keys: Vec<_> = keys.iter().map(String::as_bytes).collect();
    put_all(&kv, &keys).await;
    kv.close().await.unwrap();
    let dir = factory.database_dir(NAMESPACE, 99);
    let mut files = Vec::new();
    for entry in fs.list(&dir).await.unwrap() {
        if entry.name == Path::new("LOCK") {
            continue;
        }
        let disk = fs
            .open(&dir.join(&entry.name), roble::Access::ReadOnly)
            .await
            .unwrap();
        let len = disk.len().await.unwrap();
        let (read, buf) = disk
            .read(roble::ReadBuf::with_len(len as usize), 0, ())
            .await;
        read.unwrap();
        disk.close().await.unwrap();
        files.push((entry.name.to_string_lossy().into_owned(), buf.into_vec()));
    }
    files
}

/// Checks that the store holds the `count` keys of [`put_keys`].
async fn assert_keys(kv: &Kv<SimFs>, count: usize) {
    let mut buf = GetBuf::new();
    for i in 0..count {
        let key = format!("key-{i}");
        let found = kv
            .get(
                key.as_bytes(),
                Equal,
                IteratorOpts::NO_INTERNAL_KEYS,
                &mut buf,
            )
            .await
            .unwrap();
        assert!(found, "{key}");
        assert_eq!(buf.value(), format!("v-{key}").as_bytes());
    }
}

/// Puts the keys `key-0` to `key-<count - 1>`, which [`assert_keys`] checks.
pub(in crate::db::kvstore) async fn put_keys(kv: &Kv<SimFs>, count: usize) {
    let keys: Vec<_> = (0..count).map(|i| format!("key-{i}")).collect();
    let keys: Vec<_> = keys.iter().map(String::as_bytes).collect();
    put_all(kv, &keys).await;
}

/// Reads every chunk of `snapshot`, in order.
pub(in crate::db::kvstore) async fn read_snapshot(
    snapshot: &mut Snapshot<SimFs>,
) -> Vec<SnapshotChunk> {
    let mut chunks = Vec::new();
    while snapshot.valid() {
        chunks.push(snapshot.chunk().await.unwrap());
        snapshot.next();
    }
    chunks
}

/// Puts `entry`, encoded into the batch.
fn put_message(batch: &mut WriteBatch<'_, SimFs>, key: &[u8], entry: &StorageEntry) {
    batch
        .put_with(key, entry.encoded_len() as usize, |mut buf| {
            entry.encode(&mut buf)
        })
        .unwrap();
}

/// The key and the value that `comparison` finds from `key`, as text.
async fn get(kv: &Kv<SimFs>, key: &[u8], comparison: Comparison) -> Option<(String, String)> {
    let mut buf = GetBuf::new();
    let found = kv
        .get(key, comparison, NO_INTERNAL_KEYS, &mut buf)
        .await
        .unwrap();
    found.then(|| (text(buf.key()), text(buf.value())))
}

/// The key that `comparison` finds from `key`, as text.
async fn get_key(
    kv: &Kv<SimFs>,
    key: &[u8],
    comparison: Comparison,
    opts: IteratorOpts,
) -> Option<String> {
    let mut buf = GetBuf::new();
    let found = kv.get(key, comparison, opts, &mut buf).await.unwrap();
    found.then(|| text(buf.key()))
}

fn found(key: &str, value: &str) -> Option<(String, String)> {
    Some((key.to_owned(), value.to_owned()))
}

/// The store of `shard`, with the natural encoding and `keys`, closed and
/// opened again by a factory whose caches are empty: its reads wait on the
/// disk.
async fn new_cold_kv(factory: &Factory<SimFs>, shard: i64, keys: &[&[u8]]) -> Kv<SimFs> {
    let kv = factory
        .new_kv(NAMESPACE, shard, Some(Encoder::Natural))
        .await
        .unwrap();
    put_all(&kv, keys).await;
    kv.close().await.unwrap();
    let cold = Factory::new(factory.env.clone(), factory.options.clone());
    cold.new_kv(NAMESPACE, shard, None).await.unwrap()
}

/// Puts `put`, with the value "v-" followed by the key, and deletes `delete`,
/// in one batch.
async fn put_and_delete(kv: &Kv<SimFs>, put: &[u8], delete: &[u8]) {
    let mut batch = kv.write_batch();
    batch.put(put, &[b"v-", put].concat()).unwrap();
    batch.delete(delete).unwrap();
    batch.commit().await.unwrap();
}

/// Runs `future` to its end, with each of its operations of the filesystem
/// waiting once on the disk, and runs `wait` while it waits, with the number of
/// the wait, from 1. Returns its output, and how many times it waited.
async fn run_with_disk_waits<T>(
    fs: &SimFs,
    future: impl Future<Output = T>,
    mut wait: impl AsyncFnMut(usize),
) -> (T, usize) {
    let mut future = pin!(future);
    let mut cx = Context::from_waker(Waker::noop());
    let mut waits = 0;
    fs.pause_at(1);
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return (output, waits);
        }
        waits += 1;
        wait(waits).await;
        // The operation that it waits on runs when it is polled again: the
        // next one waits
        fs.pause_at(2);
    }
}

/// The keys from the iterator's key on.
async fn keys_of(it: &mut KeyIter<SimFs>) -> Vec<Vec<u8>> {
    let mut keys = Vec::new();
    while it.is_valid() {
        keys.push(it.key().to_vec());
        it.next().await.unwrap();
    }
    keys
}

/// The keys from the iterator's key back.
async fn keys_back(it: &mut KeyIter<SimFs>) -> Vec<Vec<u8>> {
    let mut keys = Vec::new();
    while it.is_valid() {
        keys.push(it.key().to_vec());
        it.prev().await.unwrap();
    }
    keys
}

/// The keys and the values from the iterator's key on, as "key=value".
async fn entries_of(it: &mut KeyIter<SimFs>) -> Vec<String> {
    let mut entries = Vec::new();
    while it.is_valid() {
        entries.push(format!("{}={}", text(it.key()), text(it.value())));
        it.next().await.unwrap();
    }
    entries
}

async fn scan_all_keys(kv: &Kv<SimFs>, opts: IteratorOpts) -> Vec<Vec<u8>> {
    keys_of(&mut kv.range_scan(b"", b"", opts).await.unwrap()).await
}

/// The keys of Go's seek and scan tests. With the hierarchical encoding, a key
/// with a 0xff byte decodes to a key with a separator instead, which encodes
/// to another level: only its stored key keeps its position.
fn seek_scan_keys(encoder: Encoder) -> Vec<Vec<u8>> {
    let keys: &[&[u8]] = match encoder {
        Encoder::Natural => &[
            b"",
            b"a",
            b"c",
            b"e",
            KEY_BEFORE_INTERNAL_REGION,
            KEY_AFTER_INTERNAL_REGION,
        ],
        Encoder::Hierarchical => &[
            b"", b"/a", b"/a/b", b"/c", b"a\xff/", b"a\xff/b", b"b/x", b"c/y",
        ],
    };
    keys.iter().map(|key| key.to_vec()).collect()
}

/// The store of `shard` with the keys of Go's seek and scan tests, and two
/// internal keys.
async fn new_seek_scan_kv(factory: &Factory<SimFs>, shard: usize, encoder: Encoder) -> Kv<SimFs> {
    let kv = factory
        .new_kv(NAMESPACE, shard as i64, Some(encoder))
        .await
        .unwrap();
    put_all(&kv, &slices(&seek_scan_keys(encoder))).await;
    put_all(&kv, &[b"__oxia/a", b"__oxia/z"]).await;
    kv
}

/// The keys in the order of the store, as the store returns them: decoded from
/// their stored keys.
fn stored_order<K: AsRef<[u8]>>(encoder: Encoder, keys: &[K]) -> Vec<Vec<u8>> {
    let mut stored: Vec<Vec<u8>> = keys
        .iter()
        .map(|key| encoded(encoder, key.as_ref()))
        .collect();
    stored.sort();
    stored
        .iter()
        .map(|key| encoder.decode(key, &mut Vec::new()).to_vec())
        .collect()
}

/// The keys as the store returns them, as text, in their order.
fn stored_texts<K: AsRef<[u8]>>(encoder: Encoder, keys: &[K]) -> Vec<String> {
    let decoded: Vec<Vec<u8>> = keys
        .iter()
        .map(|key| {
            encoder
                .decode(&encoded(encoder, key.as_ref()), &mut Vec::new())
                .to_vec()
        })
        .collect();
    texts(&decoded)
}

/// A store whose key "b" is in a table, and "c" and "d" in another, as Go's
/// `newKVWithUnreadableSST`, closed.
async fn new_kv_with_two_tables(factory: &Factory<SimFs>) {
    let kv = new_kv(factory, Encoder::Natural).await;
    let tables: [&[&[u8]]; 2] = [&[b"b"], &[b"c", b"d"]];
    for keys in tables {
        put_all(&kv, keys).await;
        kv.flush().await.unwrap();
    }
    kv.close().await.unwrap();
}

/// Runs `read` on the store of shard 1, opened by a factory of its own, whose
/// caches are empty, once with each operation of the filesystem that the read
/// does failing in turn. The read fails, or returns what it returns when
/// nothing fails.
async fn assert_read_failures<T: PartialEq + Debug>(
    factory: &Factory<SimFs>,
    fs: &SimFs,
    read: impl AsyncFn(&Kv<SimFs>) -> Result<T, DbError>,
) {
    let open = async || {
        let cold = Factory::new(factory.env.clone(), factory.options.clone());
        cold.new_kv(NAMESPACE, 1, None).await.unwrap()
    };
    let kv = open().await;
    let expected = read(&kv).await.unwrap();
    kv.close().await.unwrap();

    let mut failures = 0;
    for n in 1.. {
        let kv = open().await;
        let ops = fs.ops();
        fs.fail_at(n);
        let result = read(&kv).await;
        fs.stop_failing();
        let failed = fs.ops() - ops >= n;
        match result {
            Ok(found) => assert_eq!(found, expected, "operation {n}"),
            Err(err) => {
                assert!(
                    err.to_string().contains("simulated failure"),
                    "operation {n}: {err}"
                );
                failures += 1;
            }
        }
        kv.close().await.unwrap();
        if !failed {
            break;
        }
    }
    assert!(failures > 0);
}

/// Asserts that the iterator is on the key `i` of `keys`, or on none if there
/// is no such key.
fn assert_iterator_at(it: &PrefixIter<SimFs>, keys: &[&Vec<u8>], i: Option<usize>, context: &str) {
    match i.and_then(|i| keys.get(i)) {
        Some(key) => {
            assert!(it.is_valid(), "{context}");
            assert_eq!(text(it.key()), text(key), "{context}");
        }
        None => assert!(!it.is_valid(), "{context}"),
    }
}

/// What the points of the metric `name` that carry `attributes` add up to, at
/// a collection of `reader`: the values of a counter or an up-down counter, or
/// the counts of a histogram.
fn collected(reader: &Reader, name: &str, attributes: &[KeyValue]) -> i64 {
    let mut metrics = ResourceMetrics::default();
    reader.collect(&mut metrics).unwrap();
    let mut points: Vec<(Vec<KeyValue>, i64)> = Vec::new();
    for scope in metrics.scope_metrics() {
        for metric in scope.metrics().filter(|metric| metric.name() == name) {
            match metric.data() {
                AggregatedMetrics::U64(MetricData::Sum(sum)) => points.extend(
                    sum.data_points()
                        .map(|p| (p.attributes().cloned().collect(), p.value() as i64)),
                ),
                AggregatedMetrics::I64(MetricData::Sum(sum)) => points.extend(
                    sum.data_points()
                        .map(|p| (p.attributes().cloned().collect(), p.value())),
                ),
                // A latency, in seconds
                AggregatedMetrics::F64(MetricData::Histogram(histogram)) => points.extend(
                    histogram
                        .data_points()
                        .map(|p| (p.attributes().cloned().collect(), p.count() as i64)),
                ),
                AggregatedMetrics::U64(MetricData::Histogram(histogram)) => points.extend(
                    histogram
                        .data_points()
                        .map(|p| (p.attributes().cloned().collect(), p.count() as i64)),
                ),
                data => panic!("{name} is neither a sum nor a histogram: {data:?}"),
            }
        }
    }
    points
        .iter()
        .filter(|(carried, _)| attributes.iter().all(|a| carried.contains(a)))
        .map(|(_, value)| value)
        .sum()
}

/// How the two keys compare in the order of the store.
fn compare(kv: &Kv<SimFs>, a: &[u8], b: &[u8]) -> Ordering {
    kv.compare_keys(a, b, &mut Vec::new(), &mut Vec::new())
}

fn encoded(encoder: Encoder, key: &[u8]) -> Vec<u8> {
    encoder.encode(key, &mut Vec::new()).to_vec()
}

fn slices(keys: &[Vec<u8>]) -> Vec<&[u8]> {
    keys.iter().map(Vec::as_slice).collect()
}

/// A key, or a value, as text: its ASCII, and its other bytes escaped.
fn text(bytes: &[u8]) -> String {
    bytes.escape_ascii().to_string()
}

fn texts<K: AsRef<[u8]>>(keys: &[K]) -> Vec<String> {
    keys.iter().map(|key| text(key.as_ref())).collect()
}

/// The error of a visit of a scan, or of the scan.
#[derive(Debug)]
enum VisitError {
    Failure,
    Store,
}

impl From<DbError> for VisitError {
    fn from(_: DbError) -> Self {
        VisitError::Store
    }
}

/// A reader of the metrics that the test keeps a handle to, to collect them
/// when it reads them: the provider owns the one it is given.
#[derive(Clone, Debug)]
struct Reader(Arc<ManualReader>);

impl MetricReader for Reader {
    fn register_pipeline(&self, pipeline: Weak<Pipeline>) {
        self.0.register_pipeline(pipeline);
    }

    fn collect(&self, metrics: &mut ResourceMetrics) -> OTelSdkResult {
        self.0.collect(metrics)
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.0.force_flush()
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.0.shutdown_with_timeout(timeout)
    }

    fn temporality(&self, kind: InstrumentKind) -> Temporality {
        self.0.temporality(kind)
    }
}

/// Runs `test` on the runtime of a core, with a factory of stores on a
/// filesystem on disk, in a directory of its own, with the options of Go's
/// `NewFactoryOptionsForTest`. A conversion renames directories, which the
/// simulated filesystem doesn't.
pub(crate) fn on_disk<T>(name: &str, test: impl AsyncFnOnce(Factory<FaultFs>, FaultFs) -> T) -> T {
    let dir = TempDir::new(name);
    crate::tests::logged(|| {
        Runtime::block_on_compio(async |runtime| {
            let fs = FaultFs::default();
            let options = FactoryOptions {
                data_dir: dir.0.join("data"),
                cache_size_mb: 1,
                use_wal: false,
                sync_data: false,
            };
            let factory = Factory::new(StoreEnv::new(fs.clone(), runtime), options);
            test(factory, fs).await
        })
        .unwrap()
    })
}

/// A directory of its own, removed once dropped, for a store on disk.
pub(crate) struct TempDir(pub(crate) PathBuf, OnDisk);

impl TempDir {
    pub(crate) fn new(name: &str) -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let id = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("oxia-kv-{name}-{}-{id}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        TempDir(dir, OnDisk::new())
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// An operation of [`FaultFs`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Op {
    Create,
    Open,
    Remove,
    Rename,
    List,
    Mkdir,
    SyncDir,
    DiskUsage,
    Lock,
    Len,
    Read,
}

type Hook = Rc<dyn Fn(Op, &Path) -> bool>;

/// The filesystem on disk, whose operations that a hook picks fail, as the Go
/// tests' `errorfs`. A rename is picked by the path it renames.
#[derive(Clone, Default)]
pub(crate) struct FaultFs {
    hook: Rc<RefCell<Option<Hook>>>,
}

impl FaultFs {
    /// Fails the operations for which `hook` holds, from here on.
    pub(crate) fn fail_when(&self, hook: impl Fn(Op, &Path) -> bool + 'static) {
        *self.hook.borrow_mut() = Some(Rc::new(hook));
    }

    /// Fails no operation any more.
    pub(crate) fn heal(&self) {
        *self.hook.borrow_mut() = None;
    }

    fn check(&self, op: Op, path: &Path) -> roble::Result<()> {
        let hook = self.hook.borrow().clone();
        if hook.is_some_and(|hook| hook(op, path)) {
            let error = format!("injected ({op:?}) {}", path.display());
            return Err(roble::Error::Io(io::Error::other(error)));
        }
        Ok(())
    }
}

impl fmt::Debug for FaultFs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FaultFs")
            .field("failing", &self.hook.borrow().is_some())
            .finish()
    }
}

impl Fs for FaultFs {
    type Disk = FaultDisk;
    type Lock = <FileFs as Fs>::Lock;

    async fn create(&self, path: &Path) -> roble::Result<FaultDisk> {
        self.check(Op::Create, path)?;
        let disk = FileFs.create(path).await?;
        Ok(self.disk(path, disk))
    }

    async fn open(&self, path: &Path, access: roble::Access) -> roble::Result<FaultDisk> {
        self.check(Op::Open, path)?;
        let disk = FileFs.open(path, access).await?;
        Ok(self.disk(path, disk))
    }

    async fn remove(&self, path: &Path) -> roble::Result<()> {
        self.check(Op::Remove, path)?;
        FileFs.remove(path).await
    }

    async fn rename(&self, from: &Path, to: &Path) -> roble::Result<()> {
        self.check(Op::Rename, from)?;
        FileFs.rename(from, to).await
    }

    async fn link(&self, from: &Path, to: &Path) -> roble::Result<()> {
        FileFs.link(from, to).await
    }

    async fn list(&self, dir: &Path) -> roble::Result<Vec<roble::DirEntry>> {
        self.check(Op::List, dir)?;
        FileFs.list(dir).await
    }

    async fn mkdir_all(&self, dir: &Path) -> roble::Result<()> {
        self.check(Op::Mkdir, dir)?;
        FileFs.mkdir_all(dir).await
    }

    async fn sync_dir(&self, dir: &Path) -> roble::Result<()> {
        self.check(Op::SyncDir, dir)?;
        FileFs.sync_dir(dir).await
    }

    async fn disk_usage(&self, dir: &Path) -> roble::Result<roble::DiskUsage> {
        self.check(Op::DiskUsage, dir)?;
        FileFs.disk_usage(dir).await
    }

    async fn lock(&self, path: &Path) -> roble::Result<Self::Lock> {
        self.check(Op::Lock, path)?;
        FileFs.lock(path).await
    }
}

impl FaultFs {
    fn disk(&self, path: &Path, disk: roble::FileDisk) -> FaultDisk {
        FaultDisk {
            disk,
            path: path.to_path_buf(),
            fs: self.clone(),
        }
    }
}

/// A file of [`FaultFs`], whose reads fail when its hook picks them.
#[derive(Debug)]
pub(crate) struct FaultDisk {
    disk: roble::FileDisk,
    path: PathBuf,
    fs: FaultFs,
}

impl Disk for FaultDisk {
    type Class = ();

    async fn len(&self) -> roble::Result<u64> {
        self.fs.check(Op::Len, &self.path)?;
        self.disk.len().await
    }

    async fn read(
        &self,
        buf: roble::ReadBuf,
        offset: u64,
        class: (),
    ) -> (roble::Result<()>, roble::ReadBuf) {
        if let Err(e) = self.fs.check(Op::Read, &self.path) {
            return (Err(e), buf);
        }
        self.disk.read(buf, offset, class).await
    }

    async fn write(&self, buf: WriteBuf, offset: u64, class: ()) -> (roble::Result<()>, WriteBuf) {
        self.disk.write(buf, offset, class).await
    }

    async fn sync(&self, class: ()) -> roble::Result<()> {
        self.disk.sync(class).await
    }

    async fn sync_data(&self, class: ()) -> roble::Result<()> {
        self.disk.sync_data(class).await
    }

    async fn set_len(&self, len: u64) -> roble::Result<()> {
        self.disk.set_len(len).await
    }

    async fn close(self) -> roble::Result<()> {
        self.disk.close().await
    }
}

/// The value of the metric `name` of the shard 1 of `namespace`, as the
/// endpoint of the metrics gives it.
pub(crate) fn kv_metric(name: &str, namespace: &str) -> Option<f64> {
    metric(name, &[&format!("oxia_namespace=\"{namespace}\"")])
}

/// The value of the series of the metric `name` whose labels have each of
/// `labels`, written `key="value"`, as the endpoint of the metrics gives it.
pub(crate) fn metric(name: &str, labels: &[&str]) -> Option<f64> {
    oxia_common::metric::gather().lines().find_map(|line| {
        let (series, value) = line.rsplit_once(' ')?;
        let series = series.strip_prefix(name)?.strip_prefix('{')?;
        let matches = labels.iter().all(|label| series.contains(label));
        matches.then(|| value.parse().unwrap())
    })
}
