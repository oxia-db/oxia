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

//! The tests of the snapshots that are left of a shard, as by a previous run.

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use oxia_db::kvstore::tests::{FaultFs, Op, TempDir};
use oxia_error::Status;
use oxia_key::compare::Encoder;

use crate::director::tests::{NAMESPACE, closing_well, new_director};
use crate::error::ShardError;
use crate::replication::GrpcReplicationProvider;
use crate::{Director, Leadership, NewTermConfig, Shard, ShardControl, ShardDirector};

/// A shard removes the snapshots that a previous run left of it, and of no
/// other shard, before it first opens, and leaves those that it makes later as it
/// goes from one state to the next.
#[compio::test]
async fn test_shards_director_removes_its_old_snapshots() {
    on_disk("old-snapshots", async |director, _, dir| {
        let own = old_snapshot(dir, 1);
        let other = old_snapshot(dir, 2);
        let sd = director.get_or_create(1, NAMESPACE).unwrap();
        assert_eq!(files(&own), ["a"]);
        sd.open(None).await.unwrap();
        assert!(files(&own).is_empty());

        let snapshot = sd.snapshot().await;
        let taken = files(snapshot.base_path());
        assert!(!taken.is_empty());
        for term in 1..=2 {
            sd.new_term(Some(term), None).await.unwrap();
            lead(&sd, term).await;
            assert_eq!(files(snapshot.base_path()), taken);
        }
        assert_eq!(files(&other), ["a"]);
        snapshot.close().await.unwrap();
        sd.close().await;
    })
    .await;
}

/// So does a shard whose files a failure closed, as the next call opens them again.
#[compio::test]
async fn a_shard_that_opens_again_removes_the_snapshots_that_are_left() {
    on_disk("snapshots-again", async |director, fs, dir| {
        let sd = director.get_or_create(1, NAMESPACE).unwrap();
        sd.new_term(Some(1), None).await.unwrap();
        // The conversion of the database closes it, and then nothing opens it
        fs.fail_when(|op, _| op == Op::Lock);
        let config = NewTermConfig {
            key_sorting: Some(Encoder::Natural),
            ..NewTermConfig::default()
        };
        sd.new_term(Some(2), Some(config)).await.unwrap_err();
        fs.heal();
        let err = sd.get_status().await.unwrap_err();
        assert!(matches!(err, ShardError::NotMember), "{err}");

        let left = old_snapshot(dir, 1);
        sd.new_term(Some(2), None).await.unwrap();
        assert!(files(&left).is_empty());
        sd.close().await;
    })
    .await;
}

/// A shard that can't remove its old snapshots doesn't open, and tries again
/// the next time.
#[compio::test]
async fn test_shards_director_open_fails_when_its_old_snapshots_cannot_be_removed() {
    on_disk("snapshots-kept", async |director, fs, dir| {
        let own = old_snapshot(dir, 1);
        let sd = director.get_or_create(1, NAMESPACE).unwrap();
        fs.fail_when(|op, _| op == Op::Remove);
        let err = sd.open(None).await.unwrap_err();
        fs.heal();
        assert!(matches!(err, ShardError::SnapshotRemovalFailed(_)), "{err}");
        let status = Status::from(err);
        assert_eq!(status.code(), oxia_error::Code::Unknown);
        let failed = "failed to delete the database snapshots: ";
        assert!(status.message().starts_with(failed), "{status:?}");
        let err = sd.get_status().await.unwrap_err();
        assert!(matches!(err, ShardError::NotMember), "{err}");
        assert_eq!(files(&own), ["a"]);

        sd.open(None).await.unwrap();
        assert!(files(&own).is_empty());
        sd.close().await;
    })
    .await;
}

/// Runs `test` on the director of a slot, whose stores and logs are on disk,
/// in the directory that it gets: the simulated filesystem lists no
/// directories, so it keeps the snapshots.
async fn on_disk(name: &str, test: impl AsyncFnOnce(Rc<DiskDirector>, FaultFs, &Path)) {
    let dir = TempDir::new(name);
    let fs = FaultFs::default();
    let director = new_director(fs.clone(), &dir.0, &dir.0.join("wal"));
    closing_well(test(director, fs, &dir.0)).await;
}

type DiskDirector = Director<FaultFs, GrpcReplicationProvider>;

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

/// Has the shard lead `term` alone.
async fn lead(sd: &Shard<FaultFs, GrpcReplicationProvider>, term: i64) {
    let leadership = Leadership {
        term,
        replication_factor: 1,
        ..Leadership::default()
    };
    sd.become_leader(leadership).await.unwrap();
}
