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

use oxia_runtime::dst;
use roble::sim::{SimDisk, SimFs};
use roble::{DirEntry, DiskUsage, FileFs};
use serde_json::Value;

use super::*;

/// The database's directory, in the simulated filesystem.
const DIR: &str = "db";

/// The MANIFESTs that Go's TestManifestGolden writes, one per directory.
const GO_MANIFESTS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../oxiad/dataserver/manifest/testdata"
);

/// The operations of a write of the `MANIFEST`, as SimFs counts them from one.
const MKDIR: u64 = 1;
const CREATE: u64 = 2;
const WRITE: u64 = 3;
const SYNC: u64 = 4;
const RENAME: u64 = 5;
const SYNC_DIR: u64 = 6;

/// The `MANIFEST` of a bound server.
const BOUND: &[u8] = br#"{"instance_id":"instance-1"}"#;

/// Go's TestNewManifestCreatesDirectoryAndFile, on the disk, where the
/// directory can be seen.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: real disk, roble FileFs")]
fn test_manifest_open_creates_directory_and_file() {
    let temp = TempDir::new("open-creates");
    let dir = temp.0.join("db");
    on_disk(async {
        let manifest = Manifest::open(FileFs, &dir).await.unwrap();
        assert!(dir.is_dir());
        assert_eq!(std::fs::read(dir.join(FILE_NAME)).unwrap(), b"{}");
        assert_eq!(manifest.instance_id(), None);
    });
}

#[test]
fn test_manifest_open_corrupted_file() {
    simulate(async |fs| {
        put(&fs, FILE_NAME, b"{not-json").await;
        let error = Manifest::open(fs.clone(), Path::new(DIR))
            .await
            .unwrap_err();
        assert!(
            matches!(&error, ManifestError::Decode { path, .. } if path.ends_with(FILE_NAME)),
            "{error}"
        );
    });
}

/// Go's TestNewManifestUnreadableFile, on the disk.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: real disk, roble FileFs")]
fn test_manifest_open_unreadable_file() {
    let temp = TempDir::new("unreadable");
    // A directory in place of the file can't be read as a file. One with a file
    // in it: an empty directory has a length of 0 on some filesystems, e.g.
    // btrfs, and a read of 0 bytes never reaches it
    let dir = temp.0.join(FILE_NAME);
    std::fs::create_dir(&dir).unwrap();
    std::fs::write(dir.join("file"), b"").unwrap();
    on_disk(async {
        let error = Manifest::open(FileFs, &temp.0).await.unwrap_err();
        assert!(
            matches!(&error, ManifestError::Read { path, .. } if path.ends_with(FILE_NAME)),
            "{error}"
        );
    });
}

/// Go's TestNewManifestFailsToCreateFile, whose directory is read-only: here
/// each operation of the write fails in turn.
#[test]
fn test_manifest_open_fails_to_create_file() {
    for op in MKDIR..=SYNC_DIR {
        simulate(async |fs| {
            // After the open of the file, which isn't there
            fs.fail_at(1 + op);
            let error = Manifest::open(fs.clone(), Path::new(DIR))
                .await
                .unwrap_err();
            assert!(
                matches!(&error, ManifestError::Write { path, .. } if path.ends_with(FILE_NAME)),
                "{op}: {error}"
            );
        });
    }
}

#[test]
fn test_manifest_set_instance_id() {
    simulate(async |fs| {
        let mut manifest = open(&fs).await;
        let ops = fs.ops();
        assert!(manifest.set_instance_id("instance-1").await.unwrap());
        assert_eq!(fs.ops() - ops, SYNC_DIR);
        assert_eq!(manifest.instance_id(), Some("instance-1"));

        // Setting the same id again is a no-op
        assert!(!manifest.set_instance_id("instance-1").await.unwrap());
        assert_eq!(fs.ops() - ops, SYNC_DIR);

        // The id survives a restart
        assert_eq!(open(&fs).await.instance_id(), Some("instance-1"));
        assert_eq!(files(&fs).await, [(FILE_NAME.into(), BOUND.to_vec())]);
    });
}

#[test]
fn test_manifest_set_instance_id_empty() {
    simulate(async |fs| {
        let mut manifest = open(&fs).await;
        let error = manifest.set_instance_id("").await.unwrap_err();
        assert!(matches!(error, ManifestError::EmptyInstanceId));
        assert_eq!(error.to_string(), "instance id must not be empty");
        assert_eq!(manifest.instance_id(), None);
    });
}

#[test]
fn test_manifest_set_instance_id_mismatch() {
    simulate(async |fs| {
        let mut manifest = open(&fs).await;
        manifest.set_instance_id("instance-1").await.unwrap();

        let error = manifest.set_instance_id("instance-2").await.unwrap_err();
        assert!(
            matches!(&error, ManifestError::OtherInstanceId { id, bound }
                if id == "instance-2" && bound == "instance-1")
        );
        assert_eq!(
            error.to_string(),
            r#"failed precondition: instance id "instance-2", bound to "instance-1""#
        );
        assert_eq!(manifest.instance_id(), Some("instance-1"));
    });
}

/// Go's TestManifestSetInstanceIDWriteError, whose directory is read-only:
/// here each operation of the write fails in turn. The server stays unbound,
/// and binds once the disk works again.
#[test]
fn test_manifest_set_instance_id_write_error() {
    for op in MKDIR..=SYNC_DIR {
        simulate(async |fs| {
            let (bound, mut manifest) = bind_failing_at(&fs, op).await;
            let error = bound.unwrap_err();
            assert!(
                matches!(&error, ManifestError::Write { path, .. } if path.ends_with(FILE_NAME)),
                "{op}: {error}"
            );
            assert_eq!(manifest.instance_id(), None, "{op}");

            assert!(manifest.set_instance_id("instance-1").await.unwrap());
            assert_eq!(files(&fs).await, [(FILE_NAME.into(), BOUND.to_vec())]);
        });
    }
}

#[test]
fn test_read_instance_id() {
    simulate(async |fs| {
        let mut manifest = open(&fs).await;
        manifest.set_instance_id("instance-1").await.unwrap();

        let instance_id = read_instance_id(&fs, Path::new(DIR)).await.unwrap();
        assert_eq!(instance_id.as_deref(), Some("instance-1"));
    });
}

/// Go's TestReadInstanceIDMissingManifest, on the disk, where the directory
/// can be seen.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: real disk, roble FileFs")]
fn test_read_instance_id_missing_manifest() {
    let temp = TempDir::new("read-missing");
    let dir = temp.0.join("db");
    on_disk(async {
        assert_eq!(read_instance_id(&FileFs, &dir).await.unwrap(), None);
    });
    assert!(!dir.exists());
}

#[test]
fn test_read_instance_id_corrupted_file() {
    simulate(async |fs| {
        put(&fs, FILE_NAME, b"{not-json").await;
        let error = read_instance_id(&fs, Path::new(DIR)).await.unwrap_err();
        assert!(
            matches!(&error, ManifestError::Decode { path, .. } if path.ends_with(FILE_NAME)),
            "{error}"
        );
    });
}

/// The `MANIFEST`s that Go's TestManifestGolden writes: each reads as the id
/// it was written with, and the Rust code writes the same bytes for it.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: real disk, roble FileFs")]
fn test_manifest_golden() {
    on_disk(async {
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
    });
}

/// Go's TestReadJSONFromFile: a file is read, an empty one holds nothing, and
/// isn't written by an open, and a missing one holds nothing either.
#[test]
fn test_read_json_from_file() {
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
    });
}

/// Go's TestWriteJSONToFileParentIsFile: the directory can't be created, and
/// nothing is written.
#[test]
fn test_write_fails_to_create_the_directory() {
    simulate(async |fs| {
        let (bound, _) = bind_failing_at(&fs, MKDIR).await;
        assert!(bound.is_err());
        assert_eq!(files(&fs).await, [(FILE_NAME.into(), b"{}".to_vec())]);
    });
}

/// Go's TestWriteJSONToFileReadOnlyDirectory: the temporary file can't be
/// created, and nothing is written.
#[test]
fn test_write_fails_to_create_the_temporary_file() {
    simulate(async |fs| {
        let (bound, _) = bind_failing_at(&fs, CREATE).await;
        assert!(bound.is_err());
        assert_eq!(files(&fs).await, [(FILE_NAME.into(), b"{}".to_vec())]);
    });
}

/// Go's TestWriteJSONToFileTempFileFailures: the write, the sync or the close
/// of the temporary file fails, which leaves the file as it was and removes the
/// temporary file. SimFs can't fail a close, so a filesystem whose disks can
/// fails it.
#[test]
fn test_write_fails_to_write_sync_or_close() {
    for op in [WRITE, SYNC] {
        simulate(async |fs| {
            let (bound, _) = bind_failing_at(&fs, op).await;
            assert!(bound.is_err(), "{op}");
            assert_eq!(files(&fs).await, [(FILE_NAME.into(), b"{}".to_vec())]);
        });
    }
    simulate(async |fs| {
        open(&fs).await;
        // The read of the open succeeds: Go doesn't look at its close either
        let failing = FailingCloseFs(fs.clone());
        let mut manifest = Manifest::open(failing, Path::new(DIR)).await.unwrap();
        let error = manifest.set_instance_id("instance-1").await.unwrap_err();
        assert!(
            matches!(&error, ManifestError::Write { path, .. } if path.ends_with(FILE_NAME)),
            "{error}"
        );
        assert_eq!(manifest.instance_id(), None);
        assert_eq!(files(&fs).await, [(FILE_NAME.into(), b"{}".to_vec())]);
    });
}

/// Go's TestWriteJSONToFileTargetIsDirectory: the rename fails, which leaves
/// the file as it was and removes the temporary file.
#[test]
fn test_write_fails_to_rename() {
    simulate(async |fs| {
        let (bound, _) = bind_failing_at(&fs, RENAME).await;
        assert!(bound.is_err());
        assert_eq!(files(&fs).await, [(FILE_NAME.into(), b"{}".to_vec())]);
    });
}

/// Go's TestWriteJSONToFileUnreadableDirectory: the sync of the directory
/// fails, after the new file took the old one's place.
#[test]
fn test_write_fails_to_sync_the_directory() {
    simulate(async |fs| {
        let (bound, manifest) = bind_failing_at(&fs, SYNC_DIR).await;
        assert!(bound.is_err());
        assert_eq!(manifest.instance_id(), None);
        assert_eq!(files(&fs).await, [(FILE_NAME.into(), BOUND.to_vec())]);
    });
}

/// A crash after any operation of a write leaves the `MANIFEST` that was there
/// before, byte for byte, until the directory is synced, and the new one after.
/// An empty file would read as unbound, so the bytes are what tell a lost write
/// from the old file. Not in the Go tests.
#[test]
fn test_manifest_crash_at_each_operation() {
    let path = Path::new(DIR).join(FILE_NAME);
    // The open of a new manifest: the open of the file that isn't there, then
    // the write of an unbound one
    for op in 0..=1 + SYNC_DIR {
        simulate(async |fs| {
            fs.fail_at(op + 1);
            let opened = Manifest::open(fs.clone(), Path::new(DIR)).await;
            fs.stop_failing();
            fs.crash();
            if op == 1 + SYNC_DIR {
                opened.unwrap();
                assert_eq!(fs.durable(&path).as_deref(), Some(&b"{}"[..]));
            } else {
                assert!(opened.is_err(), "{op}");
                assert_eq!(fs.durable(&path), None, "{op}");
            }
        });
    }
    // A bind
    for op in 0..=SYNC_DIR {
        simulate(async |fs| {
            let mut manifest = open(&fs).await;
            fs.fail_at(op + 1);
            let bound = manifest.set_instance_id("instance-1").await;
            fs.stop_failing();
            fs.crash();
            let (durable, instance_id): (&[u8], _) = if op == SYNC_DIR {
                assert!(bound.unwrap());
                (BOUND, Some("instance-1"))
            } else {
                assert!(bound.is_err(), "{op}");
                (b"{}", None)
            };
            assert_eq!(fs.durable(&path).as_deref(), Some(durable), "{op}");
            assert_eq!(open(&fs).await.instance_id(), instance_id, "{op}");
        });
    }
}

/// The ids that the bytes of a `MANIFEST` read as, `None` for an error,
/// against what Go's `json.Unmarshal` reads from them, which a Go run gave. Not
/// in the Go tests.
#[test]
fn test_manifest_decode() {
    for (json, instance_id) in [
        // Go's ReadJSONFromFile reads nothing from an empty file
        (&b""[..], Some(None)),
        (b"{}", Some(None)),
        (b"null", Some(None)),
        (br#"{"instance_id":null}"#, Some(None)),
        (br#"{"instance_id":""}"#, Some(None)),
        (br#" {"instance_id" : "a" } "#, Some(Some("a"))),
        (br#"{"instance_id":"a","other":1}"#, Some(Some("a"))),
        // Of an id that comes twice, the last string wins, and a null leaves it
        (br#"{"instance_id":"a","instance_id":"b"}"#, Some(Some("b"))),
        (br#"{"instance_id":"a","instance_id":""}"#, Some(None)),
        (
            br#"{"instance_id":"a","instance_id":null}"#,
            Some(Some("a")),
        ),
        // The other fields are skipped, whatever their values
        (br#"{"instance_id":"a","x":1e400}"#, Some(Some("a"))),
        (
            br#"{"instance_id":"a","x":{"y":[1,true,null,"z"]}}"#,
            Some(Some("a")),
        ),
        (
            br#"{"instance_id":"\u00e9\ud83d\ude00"}"#,
            Some(Some("é😀")),
        ),
        // Other fields, as Go doesn't fold a dotless i to an i, or a long s to
        // anything but an s
        ("{\"\u{131}nstance_id\":\"a\"}".as_bytes(), Some(None)),
        ("{\"\u{17f}nstance_id\":\"a\"}".as_bytes(), Some(None)),
        (br#"{"instance":"a","instance_ids":"b"}"#, Some(None)),
        // Go refuses these too
        (br#"["a"]"#, None),
        (br#""a""#, None),
        (br#"{"instance_id":5}"#, None),
        (br#"{"instance_id":5,"instance_id":"a"}"#, None),
        (br#"{"instance_id":"a","instance_id":5}"#, None),
        (br#"{"instance_id":"a","x":tru}"#, None),
        (br#"{"instance_id":"a"} x"#, None),
        (b"  ", None),
        // Go reads these: "a" for the fields in another case, and "a\u{fffd}b"
        // for a byte that isn't UTF-8 or a lone surrogate
        (br#"{"Instance_ID":"a"}"#, None),
        (br#"{"INSTANCE_ID":"a"}"#, None),
        ("{\"in\u{17f}tance_id\":\"a\"}".as_bytes(), None),
        (br#"{"instance_id":"a","INSTANCE_ID":"b"}"#, None),
        (b"{\"instance_id\":\"a\xffb\"}", None),
        (br#"{"instance_id":"a\ud800b"}"#, None),
    ] {
        let read = decode(json).ok();
        let expected = instance_id.map(|id| id.map(str::to_owned));
        assert_eq!(read, expected, "{}", json.escape_ascii());
    }
}

#[test]
fn test_error_display() {
    let path = PathBuf::from("db/MANIFEST");
    let read = ManifestError::Read {
        path: path.clone(),
        source: roble::Error::Io(io::Error::other("disk")),
    };
    assert_eq!(read.to_string(), "failed to read db/MANIFEST: disk");
    let decode = ManifestError::Decode {
        path: path.clone(),
        source: serde_json::from_slice::<Value>(b"{").unwrap_err(),
    };
    assert_eq!(
        decode.to_string(),
        "failed to decode db/MANIFEST: EOF while parsing an object at line 1 column 1"
    );
    let write = ManifestError::Write {
        path,
        source: roble::Error::Io(io::Error::other("disk")),
    };
    assert_eq!(write.to_string(), "failed to write db/MANIFEST: disk");
}

#[test]
fn test_error_source() {
    let path = PathBuf::from("db/MANIFEST");
    let read = ManifestError::Read {
        path: path.clone(),
        source: roble::Error::Io(io::Error::other("disk")),
    };
    let decode = ManifestError::Decode {
        path: path.clone(),
        source: serde_json::from_slice::<Value>(b"{").unwrap_err(),
    };
    let write = ManifestError::Write {
        path,
        source: roble::Error::Io(io::Error::other("disk")),
    };
    let other = ManifestError::OtherInstanceId {
        id: "instance-2".to_owned(),
        bound: "instance-1".to_owned(),
    };
    let sources = [read, decode, write, ManifestError::EmptyInstanceId, other]
        .map(|error| std::error::Error::source(&error).map(ToString::to_string));
    assert_eq!(
        sources,
        [
            Some("disk".to_owned()),
            Some("EOF while parsing an object at line 1 column 1".to_owned()),
            Some("disk".to_owned()),
            None,
            None,
        ]
    );
}

/// Runs `test` on a new simulated filesystem.
fn simulate<T>(test: impl AsyncFnOnce(SimFs) -> T) -> T {
    dst::run(|_| test(SimFs::new()))
}

/// Runs `test` on a compio runtime, for a test on the disk.
fn on_disk<T>(test: impl Future<Output = T>) -> T {
    compio::runtime::Runtime::new().unwrap().block_on(test)
}

/// Opens the manifest of [`DIR`].
async fn open(fs: &SimFs) -> Manifest<SimFs> {
    Manifest::open(fs.clone(), Path::new(DIR)).await.unwrap()
}

/// Binds a new manifest to "instance-1" with the operation `op` of the write
/// failing, and returns what the bind returned, and the manifest.
async fn bind_failing_at(fs: &SimFs, op: u64) -> (Result<bool, ManifestError>, Manifest<SimFs>) {
    let mut manifest = open(fs).await;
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
        let disk = fs
            .open(&dir.join(&entry.name), Access::ReadOnly)
            .await
            .unwrap();
        files.push((entry.name, read_all(&disk).await.unwrap()));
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

/// A [`SimFs`] whose disks fail to close, which SimFs can't make them do.
#[derive(Clone, Debug)]
struct FailingCloseFs(SimFs);

impl Fs for FailingCloseFs {
    type Disk = FailingCloseDisk;
    type Lock = <SimFs as Fs>::Lock;

    async fn create(&self, path: &Path) -> roble::Result<FailingCloseDisk> {
        self.0.create(path).await.map(FailingCloseDisk)
    }

    async fn open(&self, path: &Path, access: Access) -> roble::Result<FailingCloseDisk> {
        self.0.open(path, access).await.map(FailingCloseDisk)
    }

    async fn remove(&self, path: &Path) -> roble::Result<()> {
        self.0.remove(path).await
    }

    async fn rename(&self, from: &Path, to: &Path) -> roble::Result<()> {
        self.0.rename(from, to).await
    }

    async fn link(&self, from: &Path, to: &Path) -> roble::Result<()> {
        self.0.link(from, to).await
    }

    async fn list(&self, dir: &Path) -> roble::Result<Vec<DirEntry>> {
        self.0.list(dir).await
    }

    async fn mkdir_all(&self, dir: &Path) -> roble::Result<()> {
        self.0.mkdir_all(dir).await
    }

    async fn sync_dir(&self, dir: &Path) -> roble::Result<()> {
        self.0.sync_dir(dir).await
    }

    async fn disk_usage(&self, dir: &Path) -> roble::Result<DiskUsage> {
        self.0.disk_usage(dir).await
    }

    async fn lock(&self, path: &Path) -> roble::Result<Self::Lock> {
        self.0.lock(path).await
    }
}

/// A disk of [`FailingCloseFs`].
struct FailingCloseDisk(SimDisk);

impl Disk for FailingCloseDisk {
    type Class = <SimDisk as Disk>::Class;

    async fn len(&self) -> roble::Result<u64> {
        self.0.len().await
    }

    async fn read(
        &self,
        buf: ReadBuf,
        offset: u64,
        class: Self::Class,
    ) -> (roble::Result<()>, ReadBuf) {
        self.0.read(buf, offset, class).await
    }

    async fn write(
        &self,
        buf: WriteBuf,
        offset: u64,
        class: Self::Class,
    ) -> (roble::Result<()>, WriteBuf) {
        self.0.write(buf, offset, class).await
    }

    async fn sync(&self, class: Self::Class) -> roble::Result<()> {
        self.0.sync(class).await
    }

    async fn set_len(&self, len: u64) -> roble::Result<()> {
        self.0.set_len(len).await
    }

    async fn close(self) -> roble::Result<()> {
        Err(roble::Error::Io(io::Error::other(
            "simulated failure to close",
        )))
    }
}
