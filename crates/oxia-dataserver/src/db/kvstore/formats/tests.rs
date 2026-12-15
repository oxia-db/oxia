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

use roble::sim::SimFs;
use roble::{Comparison, FileFs, Options};

use super::*;
use crate::db::kvstore::tests::{NAMESPACE, put_all, simulate};

/// An up-to-date marker is left as it is. The simulated filesystem tells: a
/// marker written again would be a new file, whose name a crash takes away
/// until its directory is synced. A marker of another encoding is written.
#[test]
fn test_create_marker_leaves_up_to_date_marker_alone() {
    simulate(async |_, fs| {
        let dir = Path::new("data/default/shard-0");
        create_marker(&fs, dir, Encoder::Natural, None)
            .await
            .unwrap();
        fs.sync_dir(dir).await.unwrap();

        create_marker(&fs, dir, Encoder::Natural, Some("natural"))
            .await
            .unwrap();
        fs.crash();
        let marker = read_marker(&fs, dir).await.unwrap();
        assert_eq!(marker.as_deref(), Some("natural"));

        create_marker(&fs, dir, Encoder::Hierarchical, Some("natural"))
            .await
            .unwrap();
        let marker = read_marker(&fs, dir).await.unwrap();
        assert_eq!(marker.as_deref(), Some("hierarchical"));
    });
}

/// A marker that names no encoding is written over with the one asked for.
#[test]
fn test_kv_db_conversion_skips_unknown_marker() {
    simulate(async |factory, fs| {
        let dir = factory.database_dir(NAMESPACE, 0);
        write_marker(&fs, &dir, b"unknown-format").await;

        let kv = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Natural))
            .await
            .unwrap();
        assert_eq!(kv.encoder(), Encoder::Natural);
        kv.close().await.unwrap();
        let marker = read_marker(&fs, &dir).await.unwrap();
        assert_eq!(marker.as_deref(), Some("natural"));
    });
}

/// The marker can't be read. Go puts a directory in its place; here its read
/// fails.
#[test]
fn test_kv_db_conversion_fails_when_marker_is_unreadable() {
    simulate(async |factory, fs| {
        write_marker(&fs, &factory.database_dir(NAMESPACE, 0), b"natural").await;
        // After the look for a backup, and the marker's open
        fs.fail_at(3);
        let err = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Natural))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("(Read)"), "{err}");
    });
}

/// The marker can't be opened, with no key sorting asked for. Go puts a
/// directory in its place.
#[test]
fn test_get_key_encoder_fails_when_marker_is_unreadable() {
    simulate(async |factory, fs| {
        write_marker(&fs, &factory.database_dir(NAMESPACE, 0), b"natural").await;
        // After the look for a backup
        fs.fail_at(2);
        let err = factory.new_kv(NAMESPACE, 0, None).await.unwrap_err();
        assert!(err.to_string().contains("(Open)"), "{err}");
    });
}

/// A marker that names no encoding, with no key sorting asked for.
#[test]
fn test_get_key_encoder_fails_on_unknown_marker() {
    simulate(async |factory, fs| {
        write_marker(&fs, &factory.database_dir(NAMESPACE, 0), b"unknown-format").await;
        let err = factory.new_kv(NAMESPACE, 0, None).await.unwrap_err();
        assert!(matches!(err, KvError::UnknownKeyEncoding { .. }), "{err}");
        assert_eq!(
            err.to_string(),
            "unknown key encoding \"unknown-format\" in the marker of the store in \
             data/default/shard-0"
        );
    });
}

/// The marker can't be created: its directory, its file, its write or its
/// sync fails. Go puts a file in the way of the directory, which the simulated
/// filesystem doesn't check.
#[test]
fn test_create_marker_fails_when_path_is_under_file() {
    simulate(async |_, fs| {
        for (n, operation) in [(1, "Mkdir"), (2, "Create"), (3, "Write"), (4, "Sync")] {
            fs.fail_at(n);
            let err = create_marker(&fs, Path::new("file/db"), Encoder::Natural, None)
                .await
                .unwrap_err();
            assert!(err.to_string().contains(&format!("({operation})")), "{err}");
        }
    });
}

/// A store without a marker is in the encoding before the markers, which is
/// refused, whatever key sorting is asked for (D20). Not in the Go tests,
/// where it is converted.
#[test]
fn test_prepare_refuses_legacy_encoding() {
    simulate(async |factory, fs| {
        let dir = factory.database_dir(NAMESPACE, 0);
        fs.mkdir_all(&dir).await.unwrap();
        fs.create(&dir.join("000001.sst")).await.unwrap();
        for key_sorting in [None, Some(Encoder::Natural)] {
            let err = factory.new_kv(NAMESPACE, 0, key_sorting).await.unwrap_err();
            assert!(matches!(err, KvError::LegacyEncoding { .. }), "{err}");
            assert!(
                err.to_string().contains("has no key encoding marker"),
                "{err}"
            );
        }
    });
}

/// A store with a backup, which a conversion of the Go server that didn't
/// finish leaves, is refused before its directory or its marker is created,
/// whatever key sorting is asked for: Go stops between its two renames with the
/// store in the backup only, and after them with the converted store in place
/// too. The backup is left as it was. Not in the Go tests, where the conversion
/// is ported.
#[test]
fn test_prepare_refuses_unfinished_conversion() {
    simulate(async |factory, fs| {
        // The store of shard 0 in its backup, with a key
        let dir = factory.database_dir(NAMESPACE, 0);
        let backup = backup_dir(&dir);
        let options = || {
            Options::new()
                .caches(factory.caches.clone())
                .create_if_missing(true)
        };
        let db = roble::open_with(&factory.env, &backup, options())
            .await
            .unwrap();
        let mut batch = db.indexed_batch();
        batch.put(b"a", b"v-a").unwrap();
        batch.commit().await.unwrap();
        db.flush().await.unwrap();
        db.close().await.unwrap();
        let files = fs.list(&backup).await.unwrap();

        for key_sorting in [None, Some(Encoder::Natural)] {
            let err = factory.new_kv(NAMESPACE, 0, key_sorting).await.unwrap_err();
            assert_eq!(
                err.to_string(),
                "the store in data/default/shard-0 has a backup in data/default/shard-0-backup, \
                 from a conversion of the Go server that didn't finish: open the shard with the \
                 Go server, which puts the backup back or removes it"
            );
        }
        assert!(!holds_files(&fs, &dir).await.unwrap());
        assert_eq!(fs.list(&backup).await.unwrap(), files);
        let db = roble::open_with(&factory.env, &backup, options())
            .await
            .unwrap();
        let found = db.get(b"a", Comparison::Equal).await.unwrap();
        assert_eq!(found.map(|found| found.value), Some(b"v-a".to_vec()));
        db.close().await.unwrap();

        // With the converted store in place too
        let kv = factory
            .new_kv(NAMESPACE, 1, Some(Encoder::Natural))
            .await
            .unwrap();
        kv.close().await.unwrap();
        let backup = backup_dir(&factory.database_dir(NAMESPACE, 1));
        fs.mkdir_all(&backup).await.unwrap();
        fs.create(&backup.join("000001.sst")).await.unwrap();
        let err = factory.new_kv(NAMESPACE, 1, None).await.unwrap_err();
        assert!(matches!(err, KvError::UnfinishedConversion { .. }), "{err}");
    });
}

/// A store opens with the encoding of its marker when none is asked for, and
/// is refused when another one is, which Go converts it to. A new store takes
/// the hierarchical encoding. Not in the Go tests.
#[test]
fn test_prepare_takes_the_marker_encoding() {
    simulate(async |factory, fs| {
        let kv = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Natural))
            .await
            .unwrap();
        kv.close().await.unwrap();
        let kv = factory.new_kv(NAMESPACE, 0, None).await.unwrap();
        assert_eq!(kv.encoder(), Encoder::Natural);
        kv.close().await.unwrap();

        let err = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Hierarchical))
            .await
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "the store in data/default/shard-0 has the natural key encoding, not hierarchical: \
             converting it is not supported yet"
        );

        let kv = factory.new_kv(NAMESPACE, 1, None).await.unwrap();
        assert_eq!(kv.encoder(), Encoder::Hierarchical);
        kv.close().await.unwrap();
        let marker = read_marker(&fs, &factory.database_dir(NAMESPACE, 1))
            .await
            .unwrap();
        assert_eq!(marker.as_deref(), Some("hierarchical"));
    });
}

/// The marker survives a crash with the store: its file is synced, and the
/// store's sync of its directory makes its name durable. Not in the Go tests.
#[test]
fn test_prepare_marker_survives_crash() {
    simulate(async |factory, fs| {
        let kv = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Natural))
            .await
            .unwrap();
        put_all(&kv, &[b"a"]).await;
        kv.close().await.unwrap();

        fs.crash();
        let kv = factory.new_kv(NAMESPACE, 0, None).await.unwrap();
        assert_eq!(kv.encoder(), Encoder::Natural);
        kv.close().await.unwrap();
    });
}

/// On a real filesystem, the directory of a new store doesn't exist: there is
/// no marker, and nothing in it. Not in the Go tests.
#[test]
fn test_prepare_without_directory() {
    let dir = std::env::temp_dir().join(format!("oxia-kvstore-missing-{}", std::process::id()));
    let runtime = compio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        assert_eq!(read_marker(&FileFs, &dir).await.unwrap(), None);
        assert!(!holds_files(&FileFs, &dir).await.unwrap());
    });
}

/// Writes a marker that holds `name`, and syncs it.
async fn write_marker(fs: &SimFs, dir: &Path, name: &[u8]) {
    fs.mkdir_all(dir).await.unwrap();
    let disk = fs.create(&dir.join(MARKER_FILE_NAME)).await.unwrap();
    let (written, _) = disk.write(WriteBuf::new(name.to_vec()), 0, ()).await;
    written.unwrap();
    disk.sync(()).await.unwrap();
}
