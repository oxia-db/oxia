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

/// The databases that the Go database writes, and the records that Pebble
const GO_DATABASES_DIR: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../oxiad/dataserver/database/testdata"
);

/// The key encoding of each shard of the Go databases.
const GO_DATABASES: [Encoder; 2] = [Encoder::Hierarchical, Encoder::Natural];

/// The time of the first entry of the Go databases, in milliseconds:
/// 2026-01-01T00:00:00Z.
const GOLDEN_TIMESTAMP: u64 = 1_767_225_600_000;

/// The batches that the Go database commits as it applies log entries with the
/// leader's callback, from `TestWrapperUpdateCallbackGolden` in
/// `oxiad/dataserver/controller/lead/secondary_indexes_test.go`.
const GO_BATCHES_DIR: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../oxiad/dataserver/controller/lead/testdata"
);

/// The features that the releases enable, with which the Go database wrote the
/// lists of batches: none before 0.16, the DB checksum in 0.16 and 0.17, and
/// all of them.
pub(crate) const GO_BATCH_FEATURES: [&str; 3] = ["none", "checksum", "all"];

/// roble reads every record of the databases that the Go database writes, as
/// Pebble reads them. Each has a table in L6, which Pebble compressed, and one
/// in L0 that shadows some of its records: an overwrite, a deletion and a range
/// deletion. The keys decode under the encoding that the database's marker
/// names, and each value is a message that Rust encodes to the same bytes.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: real disk, roble FileFs")]
fn test_db_go_databases() {
    let runtime = compio::runtime::Runtime::new().unwrap();
    let mut buf = Vec::new();
    for (shard, encoder) in GO_DATABASES.into_iter().enumerate() {
        let dir = Path::new(GO_DATABASES_DIR).join(format!("default/shard-{shard}"));
        let marker = fs::read_to_string(dir.join("oxia-key-encoding-format")).unwrap();
        assert_eq!(Encoder::from_name(&marker), Ok(encoder), "shard {shard}");

        let (levels, records) = runtime.block_on(read_database(&dir));
        assert_eq!(levels, [(0, 1), (6, 1)], "shard {shard}");
        let go_records = go_records(shard);
        assert_eq!(records.len(), go_records.len(), "shard {shard}");
        for ((key, value), (go_key, go_decoded, go_value)) in records.iter().zip(&go_records) {
            let context = format!("shard {shard}, key {}", go_decoded.escape_ascii());
            assert_eq!(key, go_key, "{context}");
            assert_eq!(value, go_value, "{context}");
            let decoded = encoder.decode(key, &mut buf);
            assert_eq!(decoded, go_decoded, "{context}");
            let encoded = if decoded.starts_with(NOTIFICATIONS_PREFIX) {
                NotificationBatch::decode_from_slice(value)
                    .unwrap()
                    .encode_to_vec()
            } else {
                StorageEntry::decode_from_slice(value)
                    .unwrap()
                    .encode_to_vec()
            };
            assert_eq!(&encoded, value, "{context}");
        }
    }
}

/// roble builds the batches that the Go database commits, byte for byte, from
/// their records, with either key encoding and the features of each release.
/// Each key decodes under the encoding and encodes back to the same bytes, and
/// each value is a message that Rust encodes to the same bytes, as are the log
/// entry that the batch applies and its value. Each batch sets the commit
/// offset to the offset of the entry, and the records of the checksum chain the
/// checksum of each batch, up to the record, to the one of the batch before.
#[test]
fn test_db_go_batches() {
    for encoder in [Encoder::Hierarchical, Encoder::Natural] {
        for features in GO_BATCH_FEATURES {
            let name = format!("{features}-{}.batches", encoder.name());
            let mut checksum = Checksum(0);
            let mut checksums = 0;
            for (line, (go_entry, go_batch)) in go_batches(&name).iter().enumerate() {
                let context = format!("{name}, line {}", line + 1);
                let entry = LogEntry::decode_from_slice(go_entry).unwrap();
                assert_eq!(&entry.encode_to_vec(), go_entry, "{context}");
                let value = LogEntryValue::decode_from_slice(&entry.value).unwrap();
                assert_eq!(value.encode_to_vec(), entry.value, "{context}");

                let mut batch = Batch::new();
                let mut commit_offsets = 0;
                let mut records = Batch::read(go_batch).unwrap();
                while let Some(record) = records.next() {
                    let record = record.unwrap();
                    let key = decode_key(encoder, record.key);
                    match (record.kind, record.value) {
                        (Kind::Set, Some(value)) if key.starts_with(NOTIFICATIONS_PREFIX) => {
                            let notifications =
                                NotificationBatch::decode_from_slice(value).unwrap();
                            assert_eq!(notifications.encode_to_vec(), value, "{context}");
                            batch.put(record.key, value).unwrap();
                        }
                        (Kind::Set, Some(value)) => {
                            let storage_entry = StorageEntry::decode_from_slice(value).unwrap();
                            assert_eq!(storage_entry.encode_to_vec(), value, "{context}");
                            if key == COMMIT_OFFSET_KEY {
                                let offset = entry.offset.to_string();
                                assert_eq!(storage_entry.value, offset.as_bytes(), "{context}");
                                commit_offsets += 1;
                            } else if key == CHECKSUM_KEY {
                                assert_eq!(records.remaining(), 0, "{context}");
                                checksum = checksum.update(batch.as_bytes());
                                let recorded = checksum.0.to_string();
                                assert_eq!(storage_entry.value, recorded.as_bytes(), "{context}");
                                checksums += 1;
                            }
                            batch.put(record.key, value).unwrap();
                        }
                        (Kind::Delete, None) => batch.delete(record.key).unwrap(),
                        (Kind::RangeDelete, Some(end)) => {
                            decode_key(encoder, end);
                            batch.delete_range(record.key, end).unwrap();
                        }
                        (kind, _) => panic!("{context}: a {} record", kind.name()),
                    }
                }
                assert_eq!(batch.as_bytes(), go_batch, "{context}");
                assert_eq!(commit_offsets, 1, "{context}");
            }
            assert_eq!(checksums > 0, features != "none", "{name}");
        }
    }
}

/// The databases that Rust writes as it applies the entries of the Go
/// databases, then records their term, hold the records that Pebble reads from
/// them, with either key encoding: the entries apply the same, through the
/// same tables. The first enables every feature, so the record of the
/// checksum, which the last entry writes, chains the bytes of every batch that
/// applied a write: they are the ones that Go commits. The term has the time
/// of Go's clock, which stays at the time of the first entry. A second run
/// closes the database and opens it again after each entry and after the
/// term: it reads back what the writes chain, the last version id, the
/// checksum and the features, and the term.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: real disk, roble FileFs")]
fn test_db_golden() {
    for reopen in [false, true] {
        simulate(async move |stores| {
            for (shard, encoder) in GO_DATABASES.into_iter().enumerate() {
                let open = async || {
                    Db::open(&stores.factory, NAMESPACE, shard as i64, Some(encoder))
                        .await
                        .unwrap()
                };
                let mut db = open().await;
                for (offset, (entry, flush)) in golden_entries().into_iter().enumerate() {
                    let timestamp = GOLDEN_TIMESTAMP + offset as u64;
                    let offset = offset as i64;
                    match entry {
                        GoldenEntry::Control(request) => {
                            control_at(&db, &request, offset, timestamp).await.unwrap();
                        }
                        GoldenEntry::Write(request) => {
                            write_with(&db, &request, offset, timestamp, &mut NoOpCallback)
                                .await
                                .unwrap();
                        }
                    }
                    if flush {
                        db.kv.flush().await.unwrap();
                    }
                    if reopen {
                        db.close().await.unwrap();
                        db = open().await;
                    }
                }
                let options = golden_term_options(encoder);
                db.update_term(1, &options, GOLDEN_TIMESTAMP).await.unwrap();
                if reopen {
                    db.close().await.unwrap();
                    db = open().await;
                }

                let context = format!("shard {shard}, reopen {reopen}");
                assert_eq!(db.read_term().await.unwrap(), (1, options), "{context}");
                let records = dump(&db).await;
                let go_records = go_records(shard);
                assert_eq!(records.len(), go_records.len(), "{context}");
                for ((key, value), (_, go_key, go_value)) in records.iter().zip(&go_records) {
                    let context = format!("{context}, key {}", go_key.escape_ascii());
                    assert_eq!(key, go_key, "{context}");
                    assert_eq!(value, go_value, "{context}");
                }
                db.close().await.unwrap();
            }
        });
    }
}

/// An entry of the Go databases.
enum GoldenEntry {
    Control(ControlRequest),
    Write(WriteRequest),
}

/// The entries of the Go databases, as Go's `goldenEntries`, each with whether
/// the database is flushed after it. The last two are left to the last flush,
/// whose table shadows records of the earlier ones: an overwrite of
/// "/a", the deletion of "/a/b", and the deletion of a range of more keys than
/// are deleted one by one.
fn golden_entries() -> Vec<(GoldenEntry, bool)> {
    let ranged = (0..=DELETE_RANGE_THRESHOLD)
        .map(|i| put(format!("/range/{i:03}"), format!("range-{i}")))
        .collect();
    vec![
        (
            GoldenEntry::Control(feature_enable(&feature::SUPPORTED)),
            false,
        ),
        (
            GoldenEntry::Write(puts(vec![
                put("/a", "a-1"),
                put("/a/b", "a/b"),
                PutRequest {
                    partition_key: Some(b"p".to_vec()),
                    client_identity: Some(b"client".to_vec()),
                    ..put("/a/b/c", "a/b/c")
                },
                put("/a//", "a//"),
                put("b", "b"),
                // Not valid UTF-8: a key can be any bytes
                put(b"/\x80", "invalid"),
                PutRequest {
                    partition_key: Some(b"p".to_vec()),
                    sequence_key_delta: vec![1],
                    ..put("/seq", "seq")
                },
            ])),
            true,
        ),
        (GoldenEntry::Write(puts(ranged)), true),
        (
            GoldenEntry::Write(WriteRequest {
                puts: vec![put("/a", "a-2")],
                deletes: vec![delete("/a/b")],
                delete_ranges: vec![delete_range("/range/", "/range/~")],
                ..Default::default()
            }),
            false,
        ),
        (GoldenEntry::Write(puts(vec![put("/c", "c")])), false),
    ]
}

/// The options of the term that the Go databases record after their entries:
/// those that `ToDbOption` takes from a new term of the shard's key sorting
/// with every feature.
fn golden_term_options(encoder: Encoder) -> TermOptions {
    let key_sorting = match encoder {
        Encoder::Hierarchical => KeySortingType::HIERARCHICAL,
        Encoder::Natural => KeySortingType::NATURAL,
    };
    let request = NewTermOptions {
        enable_notifications: true,
        key_sorting: key_sorting.into(),
        features: feature::SUPPORTED
            .iter()
            .map(|&feature| feature.into())
            .collect(),
        ..Default::default()
    };
    let bytes = request.encode_to_vec();
    let view = NewTermOptionsView::decode_view(&bytes).unwrap();
    TermOptions::of_new_term(Some(&view))
}

/// The levels of the database in `dir` that hold tables, with how many each
/// holds, and its records, as roble reads them. It opens the database without
/// writing to it.
async fn read_database(dir: &Path) -> (Vec<(u32, usize)>, Vec<(Vec<u8>, Vec<u8>)>) {
    let db = roble::open_read_only(&DefaultEnv, dir, Options::new())
        .await
        .unwrap();
    let levels = db
        .levels()
        .unwrap()
        .into_iter()
        .filter(|level| !level.tables.is_empty())
        .map(|level| (level.level, level.tables.len()))
        .collect();
    let mut records = Vec::new();
    let mut scan = db.range(..).unwrap();
    scan.first().await.unwrap();
    while scan.is_valid() {
        records.push((scan.key().to_vec(), scan.value().to_vec()));
        scan.next().await.unwrap();
    }
    drop(scan);
    db.close().await.unwrap();
    (levels, records)
}

/// The records that Pebble reads from the Go database of `shard`: the key as
/// it is stored, the key that the Go encoder decodes it to, and the value.
fn go_records(shard: usize) -> Vec<(Vec<u8>, Vec<u8>, Vec<u8>)> {
    let list = Path::new(GO_DATABASES_DIR).join(format!("shard-{shard}.records"));
    fs::read_to_string(list)
        .unwrap()
        .lines()
        .map(|line| {
            let fields: Vec<Vec<u8>> = line.split(' ').map(unhex).collect();
            let [key, decoded, value] = fields.try_into().unwrap();
            (key, decoded, value)
        })
        .collect()
}

/// The log entries and the batches of the list `name` that the Go database
/// wrote: each entry, with the batch that the database commits as it applies it.
pub(crate) fn go_batches(name: &str) -> Vec<(Vec<u8>, Vec<u8>)> {
    fs::read_to_string(Path::new(GO_BATCHES_DIR).join(name))
        .unwrap()
        .lines()
        .map(|line| {
            let fields: Vec<Vec<u8>> = line.split(' ').map(unhex).collect();
            let [entry, batch] = fields.try_into().unwrap();
            (entry, batch)
        })
        .collect()
}

/// The key that `encoder` decodes `encoded` to, which it encodes back to the
/// same bytes.
pub(in crate::db) fn decode_key(encoder: Encoder, encoded: &[u8]) -> Vec<u8> {
    let key = encoder.decode(encoded, &mut Vec::new()).to_vec();
    let context = key.escape_ascii().to_string();
    assert_eq!(encoder.encode(&key, &mut Vec::new()), encoded, "{context}");
    key
}

/// The bytes that `hex` spells, two hexadecimal digits each.
fn unhex(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}
