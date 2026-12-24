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

//! The tests of the snapshots that a previous run left of a shard.

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use oxia_db::kvstore::tests::{FaultFs, Op, TempDir};
use oxia_error::Status;
use oxia_rt::Runtime;

use super::fixtures::{NAMESPACE, new_director};
use crate::controller::shard_director::shard_controller::ShardController;
use crate::controller::shard_director::shard_director::ShardDirector;
use crate::error::DirectorError;
use crate::rpc::rpc_provider::ReplicationRpcProvider;

/// A shard removes the snapshots that a previous run left of it, and of no
/// other shard, before it first opens a leader or a follower, and leaves those
/// that it makes later as it switches between them.
#[test]
fn test_shards_director_removes_its_old_snapshots_once() {
    for leading in [true, false] {
        on_disk("old-snapshots", async |director, _, dir| {
            let own = old_snapshot(dir, 1);
            let other = old_snapshot(dir, 2);
            let sd = director.get_or_create(1).unwrap();
            assert_eq!(files(&own), ["a"]);
            open(&sd, leading).await.unwrap();
            assert!(files(&own).is_empty());

            let checkpoint = sd.checkpoint().await.unwrap();
            let taken = files(checkpoint.snapshot.base_path());
            assert!(!taken.is_empty());
            for leading in [!leading, leading] {
                open(&sd, leading).await.unwrap();
                assert_eq!(files(checkpoint.snapshot.base_path()), taken);
            }
            assert_eq!(files(&other), ["a"]);
            checkpoint.snapshot.close().await.unwrap();
            sd.close_controller().await;
        });
    }
}

/// A shard that can't remove its old snapshots doesn't open, and tries again
/// the next time.
#[test]
fn test_shards_director_open_fails_when_its_old_snapshots_cannot_be_removed() {
    for leading in [true, false] {
        on_disk("snapshots-kept", async |director, fs, dir| {
            let own = old_snapshot(dir, 1);
            let sd = director.get_or_create(1).unwrap();
            fs.fail_when(|op, _| op == Op::Remove);
            let err = open(&sd, leading).await.unwrap_err();
            fs.heal();
            assert!(matches!(err, DirectorError::Snapshots(_)), "{err}");
            let status = Status::from(err);
            assert_eq!(status.code(), oxia_error::Code::Unknown);
            let failed = "failed to delete the database snapshots: ";
            assert!(status.message().starts_with(failed), "{status:?}");
            let err = sd.commit_offset().unwrap_err();
            assert!(matches!(err, DirectorError::NotMember), "{err}");
            assert_eq!(files(&own), ["a"]);

            open(&sd, leading).await.unwrap();
            assert!(files(&own).is_empty());
            sd.close_controller().await;
        });
    }
}

/// Runs `test` on the director of a core, whose stores and logs are on disk,
/// in the directory that it gets: the simulated filesystem lists no
/// directories, so it keeps the snapshots.
fn on_disk(name: &str, test: impl AsyncFnOnce(Rc<DiskDirector>, FaultFs, &Path)) {
    let dir = TempDir::new(name);
    oxia_db::tests::logged(|| {
        Runtime::block_on_compio(async |runtime| {
            let fs = FaultFs::default();
            let director = new_director(
                fs.clone(),
                runtime,
                &dir.0,
                &dir.0.join("wal"),
                Rc::default(),
            );
            test(director, fs, &dir.0).await;
        })
        .expect("compio starts");
    });
}

type DiskDirector = ShardDirector<FaultFs, ReplicationRpcProvider>;

/// Leaves a snapshot of `shard` in `dir`, as a previous run does: its
/// directory, with the file `a`.
fn old_snapshot(dir: &Path, shard: i64) -> PathBuf {
    let snapshot = dir.join(format!("data/snapshots/shard-{shard}/snapshot-1"));
    std::fs::create_dir_all(&snapshot).unwrap();
    std::fs::write(snapshot.join("a"), b"a").unwrap();
    snapshot
}

/// The names of the files in `dir`, sorted.
fn files(dir: &Path) -> Vec<OsString> {
    let entries = std::fs::read_dir(dir).unwrap();
    let mut names: Vec<_> = entries.map(|entry| entry.unwrap().file_name()).collect();
    names.sort();
    names
}

/// Opens the leader of the shard, or its follower.
async fn open(
    sd: &ShardController<FaultFs, ReplicationRpcProvider>,
    leading: bool,
) -> Result<(), DirectorError> {
    if leading {
        sd.get_or_create_leader(NAMESPACE, None).await.map(drop)
    } else {
        sd.get_or_create_follower(NAMESPACE, -1, None)
            .await
            .map(drop)
    }
}
