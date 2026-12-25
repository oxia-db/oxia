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
use std::future::pending;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use oxia_db::kvstore::tests::{FaultFs, Op, TempDir};
use oxia_error::Status;
use oxia_rt::Runtime;

use crate::controller::shard_director::ShardDirector;
use crate::controller::shard_director::tests::{NAMESPACE, new_director};
use crate::controller::term::Leadership;
use crate::error::ShardError;
use crate::rpc::rpc_provider::ReplicationRpcProvider;
use crate::shard::ShardHandle;

/// A shard removes the snapshots that a previous run left of it, and of no
/// other shard, before it first opens, and leaves those that it makes later as it
/// goes from one role to the next.
#[test]
fn test_shards_director_removes_its_old_snapshots_once() {
    on_disk("old-snapshots", async |director, _, dir| {
        let own = old_snapshot(dir, 1);
        let other = old_snapshot(dir, 2);
        let sd = director.get_or_create(1).unwrap();
        assert_eq!(files(&own), ["a"]);
        sd.open(NAMESPACE, None).await.unwrap();
        assert!(files(&own).is_empty());

        let checkpoint = sd.checkpoint().await.unwrap();
        let taken = files(checkpoint.snapshot.base_path());
        assert!(!taken.is_empty());
        for term in 1..=2 {
            sd.new_term(NAMESPACE, term, None).await.unwrap();
            lead(&sd, term).await;
            assert_eq!(files(checkpoint.snapshot.base_path()), taken);
        }
        assert_eq!(files(&other), ["a"]);
        checkpoint.snapshot.close().await.unwrap();
        sd.close().await.unwrap();
    });
}

/// A shard that can't remove its old snapshots doesn't open, and tries again
/// the next time.
#[test]
fn test_shards_director_open_fails_when_its_old_snapshots_cannot_be_removed() {
    on_disk("snapshots-kept", async |director, fs, dir| {
        let own = old_snapshot(dir, 1);
        let sd = director.get_or_create(1).unwrap();
        fs.fail_when(|op, _| op == Op::Remove);
        let err = sd.open(NAMESPACE, None).await.unwrap_err();
        fs.heal();
        assert!(matches!(err, ShardError::Snapshots(_)), "{err}");
        let status = Status::from(err);
        assert_eq!(status.code(), oxia_error::Code::Unknown);
        let failed = "failed to delete the database snapshots: ";
        assert!(status.message().starts_with(failed), "{status:?}");
        let err = sd.commit_offset().await.unwrap_err();
        assert!(matches!(err, ShardError::NotMember), "{err}");
        assert_eq!(files(&own), ["a"]);

        sd.open(NAMESPACE, None).await.unwrap();
        assert!(files(&own).is_empty());
        sd.close().await.unwrap();
    });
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

/// Has the shard lead `term` alone.
async fn lead(sd: &ShardHandle<FaultFs, ReplicationRpcProvider>, term: i64) {
    let leadership = Leadership {
        term,
        replication_factor: 1,
        ..Leadership::default()
    };
    let led = sd.become_leader(NAMESPACE, &leadership, pending());
    led.await.unwrap();
}
