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
use roble::{Disk, FileFs, WriteBuf};

use super::*;

/// The database's directory, in the simulated filesystem.
const DIR: &str = "db";

/// The MANIFESTs that Go's TestManifestGolden writes, one per directory.
const GO_MANIFESTS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../oxiad/dataserver/manifest/testdata"
);

/// How many operations a write of the `MANIFEST` has, as SimFs counts them from one.
const WRITE_OPS: u64 = 6;

/// The `MANIFEST` of a bound server.
const BOUND: &[u8] = br#"{"instance_id":"instance-1"}"#;

/// Go's TestNewManifestCreatesDirectoryAndFile, on the disk, where the
/// directory can be seen.
#[compio::test]
async fn test_manifest_open_creates_directory_and_file() {
    let temp = TempDir::new("open-creates");
    let dir = temp.0.join("db");
    let manifest = Manifest::open(FileFs, &dir).await.unwrap();
    assert!(dir.is_dir());
    assert_eq!(std::fs::read(dir.join(FILE_NAME)).unwrap(), b"{}");
    assert_eq!(manifest.instance_id(), None);
}

#[compio::test]
async fn test_manifest_open_corrupted_file() {
    simulate(async |fs| {
        put(&fs, FILE_NAME, b"{not-json").await;
        let error = Manifest::open(fs.clone(), Path::new(DIR))
            .await
            .unwrap_err();
        assert!(
            matches!(&error, SlotError::ManifestInvalid { path, .. } if path.ends_with(FILE_NAME)),
            "{error}"
        );
    })
    .await;
}

/// Go's TestNewManifestUnreadableFile, on the disk.
#[compio::test]
async fn test_manifest_open_unreadable_file() {
    let temp = TempDir::new("unreadable");
    // A directory in place of the file can't be read as a file. One with a file
    // in it: an empty directory has a length of 0 on some filesystems, e.g.
    // btrfs, and a read of 0 bytes never reaches it
    let dir = temp.0.join(FILE_NAME);
    std::fs::create_dir(&dir).unwrap();
    std::fs::write(dir.join("file"), b"").unwrap();
    let error = Manifest::open(FileFs, &temp.0).await.unwrap_err();
    assert!(
        matches!(&error, SlotError::ManifestReadFailed { path, .. } if path.ends_with(FILE_NAME)),
        "{error}"
    );
}

/// Go's TestNewManifestFailsToCreateFile, whose directory is read-only: here
/// each operation of the write fails in turn.
#[compio::test]
async fn test_manifest_open_fails_to_create_file() {
    for op in 1..=WRITE_OPS {
        simulate(async |fs| {
            // After the open of the file, which isn't there
            fs.fail_at(1 + op);
            let error = Manifest::open(fs.clone(), Path::new(DIR))
                .await
                .unwrap_err();
            assert!(
                matches!(&error, SlotError::ManifestWriteFailed { path, .. } if path.ends_with(FILE_NAME)),
                "{op}: {error}"
            );
        })
        .await;
    }
}

#[compio::test]
async fn test_manifest_set_instance_id() {
    simulate(async |fs| {
        let manifest = open(&fs).await;
        let shared = manifest.shared_instance_id();
        let ops = fs.ops();
        let bound = manifest.set_instance_id("instance-1").await.unwrap();
        assert_eq!(shared.get().unwrap(), "instance-1");
        assert_eq!(bound, Binding::Bound);
        assert_eq!(fs.ops() - ops, WRITE_OPS);
        assert_eq!(manifest.instance_id(), Some("instance-1"));

        // Setting the same id again is a no-op
        let again = manifest.set_instance_id("instance-1").await.unwrap();
        assert_eq!(again, Binding::AlreadyBound);
        assert_eq!(fs.ops() - ops, WRITE_OPS);

        // The id survives a restart
        assert_eq!(open(&fs).await.instance_id(), Some("instance-1"));
        assert_eq!(files(&fs).await, [(FILE_NAME.into(), BOUND.to_vec())]);
    })
    .await;
}

#[compio::test]
async fn test_manifest_set_instance_id_empty() {
    simulate(async |fs| {
        let manifest = open(&fs).await;
        let error = manifest.set_instance_id("").await.unwrap_err();
        assert!(matches!(error, SlotError::InstanceIdEmpty));
        assert_eq!(error.to_string(), "instance id must not be empty");
        assert_eq!(manifest.instance_id(), None);
    })
    .await;
}

#[compio::test]
async fn test_manifest_set_instance_id_mismatch() {
    simulate(async |fs| {
        let manifest = open(&fs).await;
        manifest.set_instance_id("instance-1").await.unwrap();

        let error = manifest.set_instance_id("instance-2").await.unwrap_err();
        assert!(matches!(&error, SlotError::InstanceIdMismatch { id, bound }
                if id == "instance-2" && bound == "instance-1"));
        assert_eq!(
            error.to_string(),
            r#"failed precondition: instance id "instance-2", bound to "instance-1""#
        );
        assert_eq!(manifest.instance_id(), Some("instance-1"));
    })
    .await;
}

/// Go's TestManifestSetInstanceIDWriteError, whose directory is read-only:
/// here each operation of the write fails in turn. The server stays unbound,
/// and binds once the disk works again.
#[compio::test]
async fn test_manifest_set_instance_id_write_error() {
    for op in 1..=WRITE_OPS {
        simulate(async |fs| {
            let (bound, manifest) = bind_failing_at(&fs, op).await;
            let error = bound.unwrap_err();
            assert!(
                matches!(&error, SlotError::ManifestWriteFailed { path, .. } if path.ends_with(FILE_NAME)),
                "{op}: {error}"
            );
            assert_eq!(manifest.instance_id(), None, "{op}");
            assert_eq!(manifest.shared_instance_id().get(), None, "{op}");

            let bound = manifest.set_instance_id("instance-1").await.unwrap();
            assert_eq!(bound, Binding::Bound);
            assert_eq!(files(&fs).await, [(FILE_NAME.into(), BOUND.to_vec())]);
        })
        .await;
    }
}

#[compio::test]
async fn test_read_instance_id() {
    simulate(async |fs| {
        let manifest = open(&fs).await;
        manifest.set_instance_id("instance-1").await.unwrap();

        let instance_id = read_instance_id(&fs, Path::new(DIR)).await.unwrap();
        assert_eq!(instance_id.as_deref(), Some("instance-1"));
    })
    .await;
}

/// Go's TestReadInstanceIDMissingManifest, on the disk, where the directory
/// can be seen.
#[compio::test]
async fn test_read_instance_id_missing_manifest() {
    let temp = TempDir::new("read-missing");
    let dir = temp.0.join("db");
    assert_eq!(read_instance_id(&FileFs, &dir).await.unwrap(), None);
    assert!(!dir.exists());
}

#[compio::test]
async fn test_read_instance_id_corrupted_file() {
    simulate(async |fs| {
        put(&fs, FILE_NAME, b"{not-json").await;
        let error = read_instance_id(&fs, Path::new(DIR)).await.unwrap_err();
        assert!(
            matches!(&error, SlotError::ManifestInvalid { path, .. } if path.ends_with(FILE_NAME)),
            "{error}"
        );
    })
    .await;
}

/// The `MANIFEST`s that Go's TestManifestGolden writes: each reads as the id
/// it was written with, and the Rust code writes the same bytes for it.
#[compio::test]
async fn test_manifest_golden() {
    for (name, instance_id) in [
        ("unbound", None),
        ("bound", Some("0b9f3c2e-5d4a-4e1b-9c8d-7f6e5a4b3c2d")),
        (
            "escaped",
            Some("\"\\\u{8}\u{c}\n\r\t\0\u{1}\u{1f}<>&\u{2028}\u{2029}/'\u{7f}é☃😀"),
        ),
    ] {
        let dir = Path::new(GO_MANIFESTS).join(name);
        // Read only: Manifest::open would write a missing file
        let read = read_instance_id(&FileFs, &dir).await.unwrap();
        assert_eq!(read.as_deref(), instance_id, "{name}");
        let go = std::fs::read(dir.join(FILE_NAME)).unwrap();
        assert_eq!(encode(instance_id), go, "{name}");
    }
}

/// Go's TestReadJSONFromFile: a file is read, an empty one holds nothing, and
/// isn't written by an open, and a missing one holds nothing either.
#[compio::test]
async fn test_read_json_from_file() {
    simulate(async |fs| {
        let dir = Path::new(DIR);
        assert_eq!(read_instance_id(&fs, dir).await.unwrap(), None);

        put(&fs, FILE_NAME, b"").await;
        assert_eq!(read_instance_id(&fs, dir).await.unwrap(), None);
        assert_eq!(open(&fs).await.instance_id(), None);
        assert_eq!(files(&fs).await, [(FILE_NAME.into(), vec![])]);

        put(&fs, FILE_NAME, BOUND).await;
        let instance_id = read_instance_id(&fs, dir).await.unwrap();
        assert_eq!(instance_id.as_deref(), Some("instance-1"));
    })
    .await;
}

/// What a write that a crash cut left is found by its name, and the next write
/// takes it away.
#[compio::test]
async fn test_manifest_replaces_what_a_cut_write_left() {
    simulate(async |fs| {
        put(
            &fs,
            ".MANIFEST.tmp",
            b"{\"instance_id\":\"a longer id than the next",
        )
        .await;
        assert_eq!(open(&fs).await.instance_id(), None);
        assert_eq!(files(&fs).await, [(FILE_NAME.into(), b"{}".to_vec())]);
    })
    .await;
}

/// Runs `test` on a new simulated filesystem.
async fn simulate<T>(test: impl AsyncFnOnce(SimFs) -> T) -> T {
    test(SimFs::new()).await
}

/// Opens the manifest of [`DIR`].
async fn open(fs: &SimFs) -> Manifest<SimFs> {
    Manifest::open(fs.clone(), Path::new(DIR)).await.unwrap()
}

/// Binds a new manifest to "instance-1" with the operation `op` of the write
/// failing, and returns what the bind returned, and the manifest.
async fn bind_failing_at(fs: &SimFs, op: u64) -> (Result<Binding, SlotError>, Manifest<SimFs>) {
    let manifest = open(fs).await;
    fs.fail_at(op);
    let bound = manifest.set_instance_id("instance-1").await;
    fs.stop_failing();
    (bound, manifest)
}

/// Writes `bytes` to the file `name` of [`DIR`], durably.
async fn put(fs: &SimFs, name: &str, bytes: &[u8]) {
    let dir = Path::new(DIR);
    fs.mkdir_all(dir).await.unwrap();
    let disk = fs.create(&dir.join(name)).await.unwrap();
    let (written, _) = disk.write(WriteBuf::new(bytes.to_vec()), 0, ()).await;
    written.unwrap();
    disk.sync(()).await.unwrap();
    fs.sync_dir(dir).await.unwrap();
}

/// The names and the bytes of the files of [`DIR`].
async fn files(fs: &SimFs) -> Vec<(PathBuf, Vec<u8>)> {
    let dir = Path::new(DIR);
    let mut files = vec![];
    for entry in fs.list(dir).await.unwrap() {
        let bytes = read_file(fs, &dir.join(&entry.name)).await.unwrap();
        files.push((entry.name, bytes.unwrap()));
    }
    files
}

/// A directory of the system's temporary directory, removed when dropped.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("oxia-manifest-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        TempDir(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
