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

use buffa::Message;
use oxia_crc::Checksum;
use oxia_ds_key::compare::Encoder;
use oxia_proto::proto::StorageEntry;
use roble::roble_format::batch::Batch;
use roble::roble_format::key::Kind;
use roble::sim::SimFs;

use super::super::*;
use super::fixtures::*;
use crate::kvstore::Comparison::Equal;
use crate::tests::{GO_BATCH_FEATURES, decode_key, go_batches};

#[compio::test]
async fn test_kv_get_within_batch() {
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
    })
    .await;
}

/// A batch reads the range deletions it holds.
#[compio::test]
async fn test_kv_batch_get_after_delete_range() {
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
    })
    .await;
}

/// A message encoded into the batch with `put_with` reads back as its
/// encoding, from the batch and after the commit.
#[compio::test]
async fn test_kv_put_marshalable_within_batch() {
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
    })
    .await;
}

/// A batch's get fails, or finds what it finds when nothing fails, when one of
/// the operations of the filesystem fails as it reads the store.
#[compio::test]
async fn test_kv_batch_get_read_failure() {
    simulate(async |factory, fs| {
        new_kv_with_two_tables(&factory).await;
        assert_read_failures(&factory, &fs, async |kv: &Kv<SimFs>| {
            let mut batch = kv.write_batch();
            Ok((batch.get(b"c").await?, batch.get(b"d").await?))
        })
        .await;
    })
    .await;
}

#[compio::test]
async fn test_kv_range_scan_in_batch() {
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
    })
    .await;
}

/// A batch's scan of an inverted range is empty, and an upper bound that
/// encodes to the empty key leaves the range open. Go also tells apart the
/// empty strings with a data pointer and without, which Rust doesn't have.
#[compio::test]
async fn test_kv_batch_range_scan_bounds() {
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
    })
    .await;
}

#[compio::test]
async fn test_kv_delete_range_in_batch() {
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
    })
    .await;
}

#[compio::test]
async fn test_kv_find_lower_in_batch() {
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
    })
    .await;
}

/// The kinds of keys that a range can hold are decided from its bounds alone,
/// read as the batch's range scan reads them.
#[compio::test]
async fn test_kv_batch_range_overlaps() {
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
    })
    .await;
}

#[compio::test]
async fn test_kv_batch_checksum() {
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
    })
    .await;
}

/// The checksums of a sequence of batches, each chained to the one before,
/// are the same for the same writes, committed or not.
#[compio::test]
async fn test_kv_batch_checksum_chaining() {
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
    })
    .await;
}

/// The batches that the Go database commits, written again with the batch's
/// methods from the keys they decode to, have the same size and checksum, and
/// commit. Not in the Go tests.
#[compio::test]
async fn test_write_batch_go_batches() {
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
    })
    .await;
}
