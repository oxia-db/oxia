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

use std::cell::Cell;
use std::os::unix::fs::MetadataExt;
use std::rc::Rc;

use roble::FileFs;
use roble::sim::SimFs;

use super::*;
use crate::Factory;
use crate::kvstore::tests::{FaultFs, NAMESPACE, Op, cold, on_disk, put_all, simulate};
use crate::kvstore::{IteratorConfig, Kv};

/// The keys of Go's `TestPebbleDbConversion`, in the hierarchical order.
const KEYS: [&str; 14] = [
    "/key",
    "/key/a",
    "/key/b",
    "/key/c",
    "/key/a/1",
    "/key/a/2",
    "/key/b/1",
    "/key/b/2",
    "/key/c/1",
    "/key/c/2",
    "/key/a/1/x",
    "/key/a/1/y",
    "/key/b/1/x",
    "/key/b/1/y",
];

#[compio::test]
async fn test_kv_db_conversion() {
    on_disk("conversion", async |factory, _| {
        let old_kv = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Natural))
            .await
            .unwrap();
        put_keys(&old_kv, &KEYS).await;
        old_kv.close().await.unwrap();

        let kv = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Hierarchical))
            .await
            .unwrap();
        assert_eq!(scan_all_keys(&kv).await, KEYS);
        assert_eq!(
            scan_keys(&kv, b"/key/a/", b"/key/a//").await,
            ["/key/a/1", "/key/a/2"]
        );
        kv.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_kv_db_conversion_from_hierarchical_db() {
    on_disk("from-hierarchical", async |factory, fs| {
        let kv = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Hierarchical))
            .await
            .unwrap();
        put_keys(&kv, &["/key/a", "/key/a/1", "/key/b"]).await;
        kv.close().await.unwrap();

        let kv = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Natural))
            .await
            .unwrap();
        assert_eq!(scan_all_keys(&kv).await, ["/key/a", "/key/a/1", "/key/b"]);
        kv.close().await.unwrap();
        assert_marker(&fs, &factory, "natural").await;
    })
    .await;
}

/// More keys than a batch of the copy holds, which a conversion back copies
/// again.
#[compio::test]
async fn test_kv_db_conversion_copies_full_batches() {
    on_disk("full-batches", async |factory, _| {
        let keys: Vec<String> = (0..MAX_BATCH_COUNT + 500)
            .map(|i| format!("/key/{i:05}"))
            .collect();
        let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
        let kv = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Natural))
            .await
            .unwrap();
        put_keys(&kv, &keys).await;
        kv.close().await.unwrap();

        for encoder in [Encoder::Hierarchical, Encoder::Natural] {
            let kv = factory.new_kv(NAMESPACE, 0, Some(encoder)).await.unwrap();
            assert_eq!(kv.encoder(), encoder);
            assert_eq!(scan_all_keys(&kv).await, keys);
            kv.close().await.unwrap();
        }
    })
    .await;
}

/// A conversion that stopped with the store moved to its backup: the next
/// open puts the backup back and converts it.
#[compio::test]
async fn test_kv_db_conversion_preserves_data_after_crash() {
    on_disk("crash-after-move-old", async |factory, fs| {
        let old_kv = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Natural))
            .await
            .unwrap();
        put_keys(&old_kv, &KEYS).await;
        old_kv.close().await.unwrap();
        let tmp = make_swap_tmp_db_path(&db_path(&factory), Encoder::Hierarchical);
        fs.fail_when(move |op, path| op == Op::Rename && path == tmp);

        factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Hierarchical))
            .await
            .unwrap_err();
        fs.heal();

        let kv = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Hierarchical))
            .await
            .unwrap();
        assert_eq!(scan_all_keys(&kv).await, KEYS);
        assert_eq!(
            scan_keys(&kv, b"/key/a/", b"/key/a//").await,
            ["/key/a/1", "/key/a/2"]
        );
        kv.close().await.unwrap();
    })
    .await;
}

/// The conversion is complete once the new store replaced the old one: a
/// failure to remove the old one leaves it as a backup, which the next open
/// removes.
#[compio::test]
async fn test_kv_db_cleanup_backup_after_crash_during_final_cleanup() {
    on_disk("crash-after-move-new", async |factory, fs| {
        let old_kv = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Natural))
            .await
            .unwrap();
        put_keys(&old_kv, &KEYS).await;
        old_kv.close().await.unwrap();
        let dir = db_path(&factory);
        let backup = make_db_backup_path(&dir);
        let failing = backup.clone();
        fs.fail_when(move |op, path| op == Op::Remove && path.starts_with(&failing));

        let err = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Hierarchical))
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("failed to clean up old database backup"),
            "{err}"
        );
        assert_marker(&fs, &factory, "hierarchical").await;
        fs.heal();

        let kv = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Hierarchical))
            .await
            .unwrap();
        assert_eq!(scan_all_keys(&kv).await, KEYS);
        kv.close().await.unwrap();
        assert!(!holds_files(&fs, &backup).await.unwrap());
    })
    .await;
}

/// A conversion that fails to open the new store closes the old one, or its
/// lock would fail the retry.
#[compio::test]
async fn test_kv_db_conversion_failure_closes_dbs() {
    on_disk("failure-closes-dbs", async |factory, fs| {
        let dir = new_natural_db(&factory).await;
        let tmp = make_swap_tmp_db_path(&dir, Encoder::Hierarchical);
        fs.fail_when(move |op, path| op == Op::Lock && path.starts_with(&tmp));

        let err = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Hierarchical))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("failed to open new database"),
            "{err}"
        );
        fs.heal();

        assert_retry_converts(&factory, &["/key/a"]).await;
    })
    .await;
}

/// The copy fails to read a table of the old store, after it copied the
/// keys of the other, and leaves the old store in place.
#[compio::test]
async fn test_kv_db_conversion_read_failure() {
    on_disk("read-failure", async |factory, fs| {
        let old_kv = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Natural))
            .await
            .unwrap();
        for key in ["/key/a", "/key/b"] {
            put_keys(&old_kv, &[key]).await;
            old_kv.flush().await.unwrap();
        }
        old_kv.close().await.unwrap();
        let mut tables: Vec<PathBuf> = std::fs::read_dir(db_path(&factory))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "sst"))
            .collect();
        tables.sort();
        assert_eq!(tables.len(), 2, "{tables:?}");
        let second = tables.pop().unwrap();
        fs.fail_when(move |op, path| op == Op::Read && path == second);

        // A factory of its own, whose cache holds none of the tables
        let faulty = cold(&factory);
        let err = faulty
            .new_kv(NAMESPACE, 0, Some(Encoder::Hierarchical))
            .await
            .unwrap_err();
        assert!(matches!(err, DbError::Conversion { .. }), "{err}");
        assert!(err.to_string().contains("injected (Read)"), "{err}");
        fs.heal();

        assert_retry_converts(&factory, &["/key/a", "/key/b"]).await;
    })
    .await;
}

/// The copy fails to write the new store, past a full batch of keys, and
/// leaves the old store in place. Of the calls that Go fails with failpoints,
/// the flush is the one that touches a file: the scan's creation, a put and a
/// commit without a log only fill memory.
#[compio::test]
async fn test_kv_db_conversion_copy_data_fails_when_flush_fails() {
    on_disk("copy-data", async |factory, fs| {
        let keys: Vec<String> = (0..MAX_BATCH_COUNT)
            .map(|i| format!("/key/{i:04}"))
            .collect();
        let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
        let old_kv = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Natural))
            .await
            .unwrap();
        put_keys(&old_kv, &keys).await;
        old_kv.close().await.unwrap();
        let tmp = make_swap_tmp_db_path(&db_path(&factory), Encoder::Hierarchical);
        fs.fail_when(move |op, path| {
            op == Op::Create
                && path.parent() == Some(&tmp)
                && path.extension().is_some_and(|ext| ext == "sst")
        });

        let err = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Hierarchical))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("failed to copy db data"), "{err}");
        fs.heal();

        assert_retry_converts(&factory, &keys).await;
    })
    .await;
}

/// An up-to-date marker is left as it is. The simulated filesystem tells: a
/// marker written again would be a new file, whose name a crash takes away
/// until its directory is synced. A marker of another encoding is written.
#[compio::test]
async fn test_create_marker_leaves_up_to_date_marker_alone() {
    simulate(async |_, fs| {
        let dir = Path::new("data/default/shard-0");
        create_marker(&fs, dir, Encoder::Natural).await.unwrap();
        for synced in dir.ancestors().take(3) {
            fs.sync_dir(synced).await.unwrap();
        }
        create_marker(&fs, dir, Encoder::Natural).await.unwrap();
        fs.crash();
        let marker = read_marker(&fs, dir).await.unwrap();
        assert_eq!(marker.as_deref(), Some("natural"));

        create_marker(&fs, dir, Encoder::Hierarchical)
            .await
            .unwrap();
        let marker = read_marker(&fs, dir).await.unwrap();
        assert_eq!(marker.as_deref(), Some("hierarchical"));
    })
    .await;
}

/// A marker that names no encoding is written over with the one asked for.
#[compio::test]
async fn test_kv_db_conversion_skips_unknown_marker() {
    simulate(async |factory, fs| {
        let dir = factory.dir(NAMESPACE, 0);
        write_marker(&fs, &dir, b"unknown-format").await;

        let kv = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Natural))
            .await
            .unwrap();
        assert_eq!(kv.encoder(), Encoder::Natural);
        kv.close().await.unwrap();
        let marker = read_marker(&fs, &dir).await.unwrap();
        assert_eq!(marker.as_deref(), Some("natural"));
    })
    .await;
}

/// The marker can't be read. Go puts a directory in its place; here its read
/// fails.
#[compio::test]
async fn test_kv_db_conversion_fails_when_marker_is_unreadable() {
    simulate(async |factory, fs| {
        write_marker(&fs, &factory.dir(NAMESPACE, 0), b"natural").await;
        // After the looks for the store, the mark of an install and the backup,
        // and the marker's open
        fs.fail_at(6);
        let err = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Natural))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("(Read)"), "{err}");
    })
    .await;
}

#[compio::test]
async fn test_kv_db_conversion_fails_when_leftover_backup_cannot_be_removed() {
    on_disk("leftover-backup", async |factory, fs| {
        let dir = new_natural_db(&factory).await;
        let backup = make_db_backup_path(&dir);
        std::fs::create_dir_all(&backup).unwrap();
        std::fs::write(backup.join("unremovable"), b"").unwrap();
        fs.fail_when(move |op, path| op == Op::Remove && path.starts_with(&backup));

        let err = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Natural))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("failed to remove the backup"),
            "{err}"
        );
    })
    .await;
}

/// A conversion that fails to open the old store leaves it as it was.
#[compio::test]
async fn test_kv_db_conversion_fails_when_old_db_is_locked() {
    on_disk("old-db-locked", async |factory, fs| {
        let dir = new_natural_db(&factory).await;
        let locked = dir.clone();
        fs.fail_when(move |op, path| op == Op::Lock && path.parent() == Some(&locked));

        let err = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Hierarchical))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("failed to open old database"),
            "{err}"
        );
        assert_marker(&fs, &factory, "natural").await;
    })
    .await;
}

#[compio::test]
async fn test_kv_db_conversion_fails_when_temp_db_cannot_be_created() {
    on_disk("temp-db", async |factory, fs| {
        let dir = new_natural_db(&factory).await;
        let tmp = make_swap_tmp_db_path(&dir, Encoder::Hierarchical);
        fs.fail_when(move |op, path| op == Op::Mkdir && path == tmp);

        let err = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Hierarchical))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("injected (Mkdir)"), "{err}");
        fs.heal();

        assert_retry_converts(&factory, &["/key/a"]).await;
    })
    .await;
}

#[compio::test]
async fn test_kv_db_conversion_fails_when_stale_temp_db_cannot_be_removed() {
    on_disk("stale-temp-db", async |factory, fs| {
        let dir = new_natural_db(&factory).await;
        let tmp = make_swap_tmp_db_path(&dir, Encoder::Hierarchical);
        std::fs::create_dir_all(&tmp).unwrap();
        std::fs::write(tmp.join("unremovable"), b"").unwrap();
        fs.fail_when(move |op, path| op == Op::Remove && path.starts_with(&tmp));

        let err = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Hierarchical))
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("failed to remove previous temp conversion db"),
            "{err}"
        );
        fs.heal();

        assert_retry_converts(&factory, &["/key/a"]).await;
    })
    .await;
}

/// A conversion that stopped left only the backup of the store: an open that
/// doesn't ask for a key sorting puts it back, and takes the encoding from its
/// marker.
#[compio::test]
async fn test_kv_db_conversion_restore_backup_keeps_encoding_on_unknown_sorting() {
    on_disk("restore-backup", async |factory, fs| {
        let kv = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Natural))
            .await
            .unwrap();
        // The hierarchical order is "/key/a", "/key/b", "/key/a/1"
        let keys = ["/key/a", "/key/a/1", "/key/b"];
        put_keys(&kv, &keys).await;
        kv.close().await.unwrap();
        let dir = db_path(&factory);
        let backup = make_db_backup_path(&dir);
        std::fs::rename(&dir, &backup).unwrap();
        let backup_ino = std::fs::metadata(&backup).unwrap().ino();

        let kv = factory.new_kv(NAMESPACE, 0, None).await.unwrap();
        assert_eq!(kv.encoder(), Encoder::Natural);
        assert_eq!(scan_all_keys(&kv).await, keys);
        kv.close().await.unwrap();
        assert_marker(&fs, &factory, "natural").await;
        // The store is the directory of the backup, not a converted copy of it
        assert_eq!(std::fs::metadata(&dir).unwrap().ino(), backup_ino);
        assert!(!backup.exists());
    })
    .await;
}

/// A conversion that stopped left only the backup of the store, which the
/// next open fails to put back: it fails, and keeps the backup.
#[compio::test]
async fn test_kv_db_conversion_fails_when_backup_cannot_be_restored() {
    on_disk("backup-not-restored", async |factory, fs| {
        let dir = new_natural_db(&factory).await;
        let backup = make_db_backup_path(&dir);
        std::fs::rename(&dir, &backup).unwrap();
        let failing = backup.clone();
        fs.fail_when(move |op, path| op == Op::Rename && path == failing);

        let err = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Natural))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("failed to restore the backup"),
            "{err}"
        );
        assert!(holds_files(&fs, &backup).await.unwrap());
        assert!(!dir.exists());
    })
    .await;
}

/// A failure to move the old store to its backup fails the conversion: the
/// next open converts the store again.
#[compio::test]
async fn test_kv_db_conversion_fails_when_old_db_cannot_be_backed_up() {
    on_disk("old-db-not-backed-up", async |factory, fs| {
        let dir = new_natural_db(&factory).await;
        fs.fail_when(move |op, path| op == Op::Rename && path == dir);

        let err = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Hierarchical))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("failed to backup old database"),
            "{err}"
        );
        fs.heal();

        assert_retry_converts(&factory, &["/key/a"]).await;
    })
    .await;
}

#[compio::test]
async fn test_kv_db_conversion_fails_when_new_db_cannot_be_renamed() {
    on_disk("new-db-not-renamed", async |factory, fs| {
        let dir = new_natural_db(&factory).await;
        let tmp = make_swap_tmp_db_path(&dir, Encoder::Hierarchical);
        fs.fail_when(move |op, path| op == Op::Rename && path == tmp);

        let err = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Hierarchical))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("failed to rename new database"),
            "{err}"
        );
        assert!(holds_files(&fs, &make_db_backup_path(&dir)).await.unwrap());
        fs.heal();

        assert_retry_converts(&factory, &["/key/a"]).await;
    })
    .await;
}

/// A conversion that fails at any operation of the filesystem, whichever it
/// is, leaves the store as it was or converted: the next open finishes or
/// undoes it, and the store holds its keys. Not in the Go tests, which fail
/// some of them.
#[compio::test]
async fn test_kv_db_conversion_recovers_from_failure_at_each_operation() {
    on_disk("each-operation", async |factory, fs| {
        for (shard, wanted) in [(0, Encoder::Hierarchical), (1, Encoder::Natural)] {
            let old = match wanted {
                Encoder::Hierarchical => Encoder::Natural,
                Encoder::Natural => Encoder::Hierarchical,
            };
            let mut failures = 0;
            for n in 1.. {
                let kv = factory.new_kv(NAMESPACE, shard, Some(old)).await.unwrap();
                put_keys(&kv, &KEYS).await;
                kv.close().await.unwrap();

                let count = Rc::new(Cell::new(0));
                let ops = Rc::clone(&count);
                fs.fail_when(move |_, _| {
                    ops.set(ops.get() + 1);
                    ops.get() == n
                });
                let converted = factory.new_kv(NAMESPACE, shard, Some(wanted)).await;
                fs.heal();
                let failed = count.get() >= n;
                match converted {
                    Ok(kv) => kv.close().await.unwrap(),
                    Err(err) => {
                        assert!(failed, "{err}");
                        failures += 1;
                    }
                }

                let kv = factory.new_kv(NAMESPACE, shard, None).await.unwrap();
                let encoder = kv.encoder();
                assert_eq!(scan_all_keys(&kv).await.len(), KEYS.len(), "operation {n}");
                kv.close().await.unwrap();
                let kv = factory
                    .new_kv(NAMESPACE, shard, Some(wanted))
                    .await
                    .unwrap();
                let keys = scan_all_keys(&kv).await;
                kv.close().await.unwrap();
                assert_eq!(keys, sorted(wanted), "operation {n}, from {encoder:?}");
                let dir = factory.dir(NAMESPACE, shard);
                assert!(!holds_files(&fs, &make_db_backup_path(&dir)).await.unwrap());
                if !failed {
                    break;
                }
            }
            assert!(failures > 5, "{failures}");
        }
    })
    .await;
}

/// The marker can't be opened, with no key sorting asked for. Go puts a
/// directory in its place.
#[compio::test]
async fn test_get_key_encoder_fails_when_marker_is_unreadable() {
    simulate(async |factory, fs| {
        write_marker(&fs, &factory.dir(NAMESPACE, 0), b"natural").await;
        // After the looks for the store and for the mark of an install
        fs.fail_at(3);
        let err = factory.new_kv(NAMESPACE, 0, None).await.unwrap_err();
        assert!(err.to_string().contains("(Open)"), "{err}");
    })
    .await;
}

/// A marker that names no encoding, with no key sorting asked for.
#[compio::test]
async fn test_get_key_encoder_fails_on_unknown_marker() {
    simulate(async |factory, fs| {
        write_marker(&fs, &factory.dir(NAMESPACE, 0), b"unknown-format").await;
        let err = factory.new_kv(NAMESPACE, 0, None).await.unwrap_err();
        assert!(matches!(err, DbError::UnknownKeyEncoding { .. }), "{err}");
        assert_eq!(
            err.to_string(),
            "unknown key encoding \"unknown-format\" in the marker of the store in \
             data/default/shard-0"
        );
    })
    .await;
}

/// The marker can't be created: its directory, the read of the one there, its
/// file, its write or its sync fails. Go puts a file in the way of the
/// directory, which the simulated filesystem doesn't check.
#[compio::test]
async fn test_create_marker_fails_when_path_is_under_file() {
    simulate(async |_, fs| {
        for (n, operation) in [
            (1, "Mkdir"),
            (2, "Open"),
            (3, "Create"),
            (4, "Write"),
            (5, "Sync"),
        ] {
            fs.fail_at(n);
            let dir = PathBuf::from(format!("file/db-{n}"));
            let err = create_marker(&fs, &dir, Encoder::Natural)
                .await
                .unwrap_err();
            assert!(err.to_string().contains(&format!("({operation})")), "{err}");
        }
    })
    .await;
}

/// A store without a marker is in the encoding before the markers, which is
/// refused, whatever key sorting is asked for (D20). Not in the Go tests,
/// where it is converted.
#[compio::test]
async fn test_check_convert_db_refuses_legacy_encoding() {
    simulate(async |factory, fs| {
        // Any of them beside the files that a deletion can leave
        let held = [
            "000001.sst",
            "000002.log",
            "CURRENT",
            "marker.manifest.000001.MANIFEST-000001",
        ];
        for (shard, name) in (0..).zip(held) {
            let dir = factory.dir(NAMESPACE, shard);
            fs.mkdir_all(&dir).await.unwrap();
            for name in [name, "LOCK", "MANIFEST-000001"] {
                fs.create(&dir.join(name)).await.unwrap();
            }
            for key_sorting in [None, Some(Encoder::Natural)] {
                let opened = factory.new_kv(NAMESPACE, shard, key_sorting).await;
                let err = opened.unwrap_err();
                assert!(matches!(err, DbError::LegacyEncoding { .. }), "{err}");
                assert!(
                    err.to_string().contains("has no key encoding marker"),
                    "{err}"
                );
            }
        }
    })
    .await;
}

/// A store opens with the encoding of its marker when none is asked for. A
/// new store takes the hierarchical encoding. Not in the Go tests.
#[compio::test]
async fn test_get_key_encoder_takes_the_marker_encoding() {
    simulate(async |factory, fs| {
        let kv = factory
            .new_kv(NAMESPACE, 0, Some(Encoder::Natural))
            .await
            .unwrap();
        kv.close().await.unwrap();
        let kv = factory.new_kv(NAMESPACE, 0, None).await.unwrap();
        assert_eq!(kv.encoder(), Encoder::Natural);
        kv.close().await.unwrap();

        let kv = factory.new_kv(NAMESPACE, 1, None).await.unwrap();
        assert_eq!(kv.encoder(), Encoder::Hierarchical);
        kv.close().await.unwrap();
        let marker = read_marker(&fs, &factory.dir(NAMESPACE, 1)).await.unwrap();
        assert_eq!(marker.as_deref(), Some("hierarchical"));
    })
    .await;
}

/// The marker survives a crash with the store: its file is synced, and the
/// store's sync of its directory makes its name durable. Not in the Go tests.
#[compio::test]
async fn test_create_marker_survives_crash() {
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
    })
    .await;
}

/// On a real filesystem, the directory of a new store doesn't exist: there is
/// no marker, and nothing in it. Not in the Go tests.
#[test]
fn test_get_key_encoder_without_directory() {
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

fn db_path(factory: &Factory<FaultFs>) -> PathBuf {
    factory.dir(NAMESPACE, 0)
}

/// Creates the store of shard 0 with the natural encoding, holding "/key/a",
/// as Go's `newNaturalDb`, and returns its directory.
async fn new_natural_db(factory: &Factory<FaultFs>) -> PathBuf {
    let kv = factory
        .new_kv(NAMESPACE, 0, Some(Encoder::Natural))
        .await
        .unwrap();
    put_keys(&kv, &["/key/a"]).await;
    kv.close().await.unwrap();
    db_path(factory)
}

/// Checks that the store of shard 0, which holds `keys`, now converts to the
/// hierarchical encoding.
async fn assert_retry_converts(factory: &Factory<FaultFs>, keys: &[&str]) {
    let kv = factory
        .new_kv(NAMESPACE, 0, Some(Encoder::Hierarchical))
        .await
        .unwrap();
    assert_eq!(scan_all_keys(&kv).await, keys);
    kv.close().await.unwrap();
}

async fn assert_marker(fs: &FaultFs, factory: &Factory<FaultFs>, name: &str) {
    let marker = read_marker(fs, &db_path(factory)).await.unwrap();
    assert_eq!(marker.as_deref(), Some(name));
}

async fn put_keys<F: Fs>(kv: &Kv<F>, keys: &[&str]) {
    let mut batch = kv.write_batch();
    for key in keys {
        batch.put(key.as_bytes(), b"value").unwrap();
    }
    batch.commit().await.unwrap();
}

async fn scan_all_keys<F: Fs>(kv: &Kv<F>) -> Vec<String> {
    scan_keys(kv, b"", b"").await
}

async fn scan_keys<F: Fs>(kv: &Kv<F>, lower: &[u8], upper: &[u8]) -> Vec<String> {
    let mut it = kv
        .range_scan(lower, upper, IteratorConfig::NO_INTERNAL_KEYS)
        .await
        .unwrap();
    let mut keys = Vec::new();
    while it.is_valid() {
        keys.push(String::from_utf8(it.key().to_vec()).unwrap());
        it.next().await.unwrap();
    }
    keys
}

/// [`KEYS`], in the order of `encoder`, as a scan returns them.
fn sorted(encoder: Encoder) -> Vec<String> {
    let mut keys: Vec<String> = KEYS.iter().map(|key| key.to_string()).collect();
    if encoder == Encoder::Natural {
        keys.sort();
    }
    keys
}
