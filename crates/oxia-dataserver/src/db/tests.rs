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

use std::fs;
use std::path::Path;

use buffa::Message;
use oxia_common::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::NotificationBatch;
use oxia_proto::proto::StorageEntry;
use roble::{DefaultEnv, Options};

/// The databases that the Go database writes, and the records that Pebble
/// reads back from them, from `TestDBGolden` in `db_test.go`.
const GO_DATABASES_DIR: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../oxiad/dataserver/database/testdata"
);

/// The key encoding of each shard of the Go databases.
const GO_DATABASES: [Encoder; 2] = [Encoder::Hierarchical, Encoder::Natural];

/// The start of the keys of the notification batches, whose values are not
/// storage entries.
const NOTIFICATIONS_PREFIX: &[u8] = b"__oxia/notifications/";

/// roble reads every record of the databases that the Go database writes, as
/// Pebble reads them. Each has a table in L6, which Pebble compressed, and one
/// in L0 that shadows some of its records: an overwrite, a deletion and a range
/// deletion. The keys decode under the encoding that the database's marker
/// names, and each value is a message that Rust encodes to the same bytes.
#[test]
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

/// The bytes that `hex` spells, two hexadecimal digits each.
fn unhex(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}
