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

use crate::controller::follow::follower_controller::FollowerController;
use crate::controller::follow::follower_controller::FollowerError;
use crate::controller::lead::leader_controller::LeaderError;
use crate::controller::term::{Leadership, Role, TermConfig};
use oxia_db::kvstore;
use oxia_error::ProtocolError;
use oxia_wal as wal;
use std::path::{Path, PathBuf};
use std::rc::Rc;

use buffa::{Message, MessageView};
use bytes::Bytes;
use http::HeaderMap;
use oxia_error::Status;
use oxia_proto::io::oxia::proto::v1::ListRequestView;
use oxia_proto::replication::{Append, EntryId, TruncateRequest, TruncateRequestView};
use roble::sim::SimFs;
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::ffi::OsString;
use std::future::pending;

use super::*;
use crate::controller::shards_director::{director_error::*, shards_director::*};
use crate::controller::statemachine::tests::write_entry;
use crate::rpc::rpc_provider::ReplicationRpcProvider;
use oxia_db::kvstore::tests::{FaultFs, Op, TempDir};
use oxia_db::kvstore::{FactoryOptions, StoreEnv};
use oxia_db::read_checkpoint;
use oxia_db::tests::{Logs, put, puts};
use oxia_stream::inbox::inbox;
use oxia_stream::method::{Port, find};
use oxia_stream::stream::{CoreId, Letter, Open, Streams, ToCaller};
use oxia_wal::INVALID_OFFSET;

pub const NAMESPACE: &str = "default";

#[test]
fn test_shards_director_routes_checkpoint_and_commit_offset_to_the_hosting_controller() {
    simulate(async |env| {
        // A shard led here, with two entries
        let led = env.shard(1);
        let leader = led.get_or_create_leader(NAMESPACE, None).await.unwrap();
        leader.new_term(1, None).await.unwrap();
        let leadership = Leadership {
            term: 1,
            replication_factor: 1,
            ..Leadership::default()
        };
        leader.become_leader(&leadership, pending()).await.unwrap();
        for key in ["a", "b"] {
            leader.write(puts(vec![put(key, "v")])).await.unwrap();
        }
        assert_eq!(led.commit_offset().unwrap(), 1);
        let checkpoint = led.checkpoint().await.unwrap();
        let kv = &env.director.kv_factory;
        let read = read_checkpoint(kv.env(), checkpoint.snapshot.base_path()).await;
        assert_eq!(read.unwrap().0, 1);
        checkpoint.snapshot.close().await.unwrap();
        let dir = led
            .with_database(checkpoint.generation, async |dir: &Path| dir.to_owned())
            .await
            .unwrap();
        assert_eq!(dir, kv.database_dir(NAMESPACE, 1));
        let leaders = env.director.all_leaders();
        assert_eq!(leaders.len(), 1);
        assert!(Rc::ptr_eq(&leaders[0], &leader));

        // A shard followed here, with no entry yet
        let followed = env.shard(2);
        let follower = followed
            .get_or_create_follower(NAMESPACE, 1, None)
            .await
            .unwrap();
        follower.new_term(1, None).await.unwrap();
        assert_eq!(followed.commit_offset().unwrap(), INVALID_OFFSET);
        let checkpoint = followed.checkpoint().await.unwrap();
        checkpoint.snapshot.close().await.unwrap();
        followed
            .with_database(checkpoint.generation, async |_: &Path| {})
            .await
            .unwrap();
        assert_eq!(env.director.all_leaders().len(), 1);

        // A shard not hosted here
        let absent = env.shard(3);
        let err = absent.commit_offset().unwrap_err();
        assert!(matches!(err, DirectorError::NotMember), "{err}");
        let err = absent.checkpoint().await.unwrap_err();
        assert!(matches!(err, DirectorError::NotMember), "{err}");
        let err = absent
            .with_database(0, async |_: &Path| {})
            .await
            .unwrap_err();
        assert!(matches!(err, DirectorError::NotMember), "{err}");
        assert_eq!(
            ProtocolError::from_status(&err.into()),
            Some(ProtocolError::NodeIsNotMember)
        );

        for shard in [led, followed, absent] {
            shard.close_controller().await;
        }
    });
}

#[test]
fn test_shards_director_get_or_create_follower_after_close() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.close_controller().await;

        let err = sd
            .get_or_create_follower(NAMESPACE, 1, None)
            .await
            .unwrap_err();
        assert!(matches!(err, DirectorError::Closed), "{err}");
        let err = sd.get_or_create_leader(NAMESPACE, None).await.unwrap_err();
        assert!(matches!(err, DirectorError::Closed), "{err}");
    });
}

#[test]
fn test_shards_director_checkpoint_fails_when_closed() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.close_controller().await;

        let err = sd.checkpoint().await.unwrap_err();
        assert!(matches!(err, DirectorError::Closed), "{err}");
    });
}

#[test]
fn test_shards_director_commit_offset_fails_when_closed() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.close_controller().await;

        let err = sd.commit_offset().unwrap_err();
        assert!(matches!(err, DirectorError::Closed), "{err}");
    });
}

#[test]
fn test_shards_director_with_database_fails_when_closed() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.close_controller().await;

        let err = sd
            .with_database(0, async |_: &Path| {
                panic!("the database of a closed director was used")
            })
            .await
            .unwrap_err();
        assert!(matches!(err, DirectorError::Closed), "{err}");
    });
}

#[test]
fn test_shards_director_delete_shard_leader() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        let leader = sd.leader().unwrap();
        leader.write(puts(vec![put("k1", "hello")])).await.unwrap();

        sd.delete_shard(NAMESPACE, 1).await.unwrap();
        let err = sd.leader().unwrap_err();
        assert_eq!(err, ProtocolError::ResourceUnavailable);

        // Reopen
        let sd = env.shard(1);
        let leader = sd.get_or_create_leader(NAMESPACE, None).await.unwrap();
        leader.close().await.unwrap();
    });
}

#[test]
fn test_shards_director_get_or_create_follower() {
    simulate(async |env| {
        let sd = lead(&env, 1, 2, None).await;
        let leader = sd.leader().unwrap();
        assert_eq!(leader.role(), Role::Leader);
        assert_eq!(leader.term(), 2);

        // Should fail to get closed if the term is wrong
        let err = sd
            .get_or_create_follower(NAMESPACE, 1, None)
            .await
            .unwrap_err();
        assert!(matches!(err, DirectorError::InvalidTerm { .. }), "{err}");
        assert_eq!(leader.role(), Role::Leader);

        // Will get closed if term is correct
        let follower = sd.get_or_create_follower(NAMESPACE, 2, None).await.unwrap();
        assert_eq!(leader.role(), Role::NotMember);
        let again = sd.get_or_create_follower(NAMESPACE, 2, None).await.unwrap();
        assert!(Rc::ptr_eq(&again, &follower));
        assert_eq!(sd.leader().unwrap_err(), ProtocolError::NodeIsNotLeader);

        let leader = sd.get_or_create_leader(NAMESPACE, None).await.unwrap();
        assert!(matches!(
            sd.follower(),
            Err(DirectorError::ShardNotMember { .. })
        ));
        let again = sd.get_or_create_leader(NAMESPACE, None).await.unwrap();
        assert!(Rc::ptr_eq(&again, &leader));
        sd.close_controller().await;
    });
}

#[test]
fn test_shards_director_get_or_create_follower_invalid_namespace() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.get_or_create_follower(INVALID_NAMESPACE, 1, None)
            .await
            .unwrap_err();
        let err = sd.follower().unwrap_err();
        assert!(matches!(err, DirectorError::ShardNotMember { .. }), "{err}");
        sd.close_controller().await;
    });
}

#[test]
fn test_shards_director_get_or_create_leader_follower_close_error() {
    let close_failures = Cell::new(0);
    for n in 1.. {
        let failed = Cell::new(false);
        let close_failed = Cell::new(false);
        simulate_once(async |env| {
            let sd = env.shard(1);
            let follower = follow_with_entry(&sd).await;
            let ops = env.fs.ops();
            env.fs.fail_at(n);
            let result = sd.get_or_create_leader(NAMESPACE, None).await;
            env.fs.stop_failing();
            failed.set(env.fs.ops() - ops >= n);
            if let Err(DirectorError::Follower(_)) = result {
                assert!(Rc::ptr_eq(&sd.follower().unwrap(), &follower), "{n}");
                assert!(
                    matches!(sd.leader(), Err(ProtocolError::NodeIsNotLeader)),
                    "{n}"
                );
                close_failures.set(close_failures.get() + 1);
                close_failed.set(true);
            }
            sd.close_controller().await;
        });
        if !failed.get() || (close_failures.get() > 0 && !close_failed.get()) {
            break;
        }
    }
    assert!(close_failures.get() > 0);
}

#[test]
fn test_shards_director_get_or_create_follower_leader_close_error() {
    let close_failures = Cell::new(0);
    for n in 1.. {
        let failed = Cell::new(false);
        let close_failed = Cell::new(false);
        simulate_once(async |env| {
            let sd = lead(&env, 1, 2, None).await;
            let leader = sd.leader().unwrap();
            leader.write(puts(vec![put("k", "v")])).await.unwrap();
            let ops = env.fs.ops();
            env.fs.fail_at(n);
            let result = sd.get_or_create_follower(NAMESPACE, 2, None).await;
            env.fs.stop_failing();
            failed.set(env.fs.ops() - ops >= n);
            if let Err(DirectorError::Leader(_)) = result {
                assert!(Rc::ptr_eq(&sd.leader().unwrap(), &leader), "{n}");
                close_failures.set(close_failures.get() + 1);
                close_failed.set(true);
            }
            sd.close_controller().await;
        });
        if !failed.get() || (close_failures.get() > 0 && !close_failed.get()) {
            break;
        }
    }
    assert!(close_failures.get() > 0);
}

#[test]
fn test_shards_director_delete_shard_leader_error() {
    simulate(async |env| {
        let sd = lead(&env, 1, 2, None).await;
        let leader = sd.leader().unwrap();
        let err = sd.delete_shard(NAMESPACE, 1).await.unwrap_err();
        assert!(matches!(err, DirectorError::Leader(_)), "{err}");

        // The leader stays in place
        assert!(Rc::ptr_eq(&sd.leader().unwrap(), &leader));
        sd.close_controller().await;
    });
}

/// A shard without a controller deletes through a follower opened for it,
/// which refuses an older term, and the shard stays without one. A delete
/// after the shard left the table deletes again.
#[test]
fn test_shards_director_delete_shard_without_controller() {
    simulate(async |env| {
        let sd = lead(&env, 1, 2, None).await;
        sd.close_controller().await;

        let sd = env.shard(1);
        let err = sd.delete_shard(NAMESPACE, 1).await.unwrap_err();
        assert!(matches!(err, DirectorError::Follower(_)), "{err}");
        assert!(matches!(
            sd.follower(),
            Err(DirectorError::ShardNotMember { .. })
        ));

        sd.delete_shard(NAMESPACE, 2).await.unwrap();
        sd.delete_shard(NAMESPACE, 2).await.unwrap();
    });
}

/// A controller that fails to close leaves the shard closed all the same.
#[test]
fn test_shards_director_close_when_the_controller_fails_to_close() {
    for leading in [true, false] {
        for n in 1..=40 {
            simulate_once(async |env| {
                let sd = if leading {
                    let sd = lead(&env, 1, 1, None).await;
                    let leader = sd.leader().unwrap();
                    leader.write(puts(vec![put("k", "v")])).await.unwrap();
                    sd
                } else {
                    let sd = env.shard(1);
                    let follower = sd.get_or_create_follower(NAMESPACE, 1, None).await.unwrap();
                    follower.new_term(1, None).await.unwrap();
                    sd
                };
                let fs = env.fs.clone();
                fs.fail_at(n);
                sd.close_controller().await;
                fs.stop_failing();
                assert!(sd.leader().is_err());
            });
        }
    }
}

/// A follower with an entry in its log that fails to close is logged, and
/// leaves the shard closed all the same.
#[test]
fn test_shards_director_close_logs_the_follower_that_fails_to_close() {
    let mut failed = false;
    for n in 1..=20 {
        let captured = Logs::default();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_writer({
                let captured = captured.clone();
                move || captured.clone()
            })
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            simulate_once(async |env| {
                let sd = env.shard(1);
                let follower = follow_with_entry(&sd).await;
                drop(follower);

                let fs = env.fs.clone();
                fs.fail_at(n);
                sd.close_controller().await;
                fs.stop_failing();
                assert!(sd.follower().is_err());
            });
        });
        failed = captured
            .text()
            .contains("Failed to close the follower controller");
        if failed {
            break;
        }
    }
    assert!(failed);
}

#[test]
fn test_shards_director_delete_shard_follower_error() {
    simulate(async |env| {
        let sd = env.shard(1);
        let follower = sd.get_or_create_follower(NAMESPACE, 2, None).await.unwrap();
        follower.new_term(2, None).await.unwrap();
        let err = sd.delete_shard(NAMESPACE, 1).await.unwrap_err();
        assert!(matches!(err, DirectorError::Follower(_)), "{err}");

        // The follower stays in place
        assert!(Rc::ptr_eq(&sd.follower().unwrap(), &follower));

        // Of the right term
        sd.delete_shard(NAMESPACE, 2).await.unwrap();
        assert!(matches!(sd.follower(), Err(DirectorError::Closed)));
    });
}

/// A shard that the node doesn't host is opened from its storage, to delete
/// it.
#[test]
fn test_shards_director_delete_shard_not_hosted() {
    simulate(async |env| {
        // A previous instance of the node wrote an entry in the shard
        let sd = lead(&env, 1, 1, None).await;
        let leader = sd.leader().unwrap();
        leader.write(puts(vec![put("k1", "hello")])).await.unwrap();
        sd.close_controller().await;

        let sd = env.shard(1);
        sd.delete_shard(NAMESPACE, 1).await.unwrap();
        assert!(matches!(sd.follower(), Err(DirectorError::Closed)));

        // The shard starts over empty
        let sd = env.shard(1);
        let leader = sd.get_or_create_leader(NAMESPACE, None).await.unwrap();
        let response = leader.new_term(2, None).await.unwrap();
        assert_eq!(response.head_entry_id.offset, INVALID_OFFSET);
        sd.close_controller().await;
    });
}

#[test]
fn test_shards_director_delete_shard_not_hosted_invalid_namespace() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.delete_shard(INVALID_NAMESPACE, 1).await.unwrap_err();
        sd.close_controller().await;
    });
}

/// A shard removes the snapshots that a previous run left of it, and of no
/// other shard, before it first opens a leader or a follower, and leaves those
/// that it makes later as it switches between them.
#[test]
fn test_shards_director_removes_its_old_snapshots_once() {
    for leading in [true, false] {
        on_disk("old-snapshots", async |director, _, dir| {
            let own = old_snapshot(dir, 1);
            let other = old_snapshot(dir, 2);
            let sd = director.new_shard(1, Box::new(NoTable));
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
            let sd = director.new_shard(1, Box::new(NoTable));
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

/// The key sorting of a new term opens the store of a new shard with it.
#[test]
fn test_shards_director_get_or_create_leader_with_key_sorting() {
    for (key_sorting, expected) in [
        (Encoder::Natural, ["a/b", "aa"]),
        (Encoder::Hierarchical, ["aa", "a/b"]),
    ] {
        simulate_once(async |env| {
            let sd = lead(&env, 1, 1, Some(key_sorting)).await;
            let leader = sd.leader().unwrap();
            leader
                .write(puts(vec![put("aa", "v"), put("a/b", "v")]))
                .await
                .unwrap();
            let request = ListRequestView {
                start_inclusive: b"a",
                end_exclusive: b"z/z/z",
                ..ListRequestView::default()
            };
            let mut keys = Vec::new();
            leader
                .list(&request, async |key: &[u8]| {
                    keys.push(String::from_utf8(key.to_vec()).unwrap());
                    Ok(())
                })
                .await
                .unwrap();
            assert_eq!(keys, expected, "{key_sorting:?}");
            sd.close_controller().await;
        });
    }
}

#[test]
fn test_shards_director_debug() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.settle().await;
        assert_eq!(sd.shard(), 1);
        assert_eq!(
            format!("{sd:?}"),
            "ShardDirector { shard: 1, closed: false, .. }"
        );
        sd.close_controller().await;
    });
}

#[test]
fn test_director_error_status() {
    let status = Status::from(DirectorError::Closed);
    assert_eq!(
        ProtocolError::from_status(&status),
        Some(ProtocolError::ResourceUnavailable)
    );
    let status = Status::from(DirectorError::InvalidTerm {
        term: 1,
        current: 2,
    });
    assert_eq!(
        ProtocolError::from_status(&status),
        Some(ProtocolError::InvalidTerm)
    );
    let status = Status::from(DirectorError::ShardNotMember { shard: 1 });
    assert_eq!(status.code(), oxia_error::Code::Unknown);
    let status = Status::from(DirectorError::Leader(LeaderError::Closed));
    assert_eq!(
        ProtocolError::from_status(&status),
        Some(ProtocolError::ResourceUnavailable)
    );
    let status = Status::from(DirectorError::Follower(FollowerError::Closed));
    assert_eq!(
        ProtocolError::from_status(&status),
        Some(ProtocolError::ResourceConflict)
    );
}

const INVALID_NAMESPACE: &str = "../invalid";

/// Runs `test` on the director of a core, whose stores and logs are on disk,
/// in the directory that it gets: the simulated filesystem lists no
/// directories, so it keeps the snapshots.
fn on_disk(name: &str, test: impl AsyncFnOnce(Rc<DiskDirector>, FaultFs, &Path)) {
    let dir = TempDir::new(name);
    oxia_db::tests::logged(|| {
        Runtime::block_on_compio(async |runtime| {
            let fs = FaultFs::default();
            let director = new_director(fs.clone(), runtime, &dir.0, Rc::default());
            test(director, fs, &dir.0).await;
        })
        .expect("compio starts");
    });
}

type DiskDirector = ShardsDirector<FaultFs, ReplicationRpcProvider>;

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
    sd: &ShardDirector<FaultFs, ReplicationRpcProvider>,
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

/// The director of `shard`, whose leader leads `term` alone, with the store
/// of `key_sorting`.
async fn follow_with_entry(sd: &Sd) -> Rc<FollowerController<SimFs>> {
    let follower = sd.get_or_create_follower(NAMESPACE, 1, None).await.unwrap();
    follower.new_term(1, None).await.unwrap();
    let truncate = TruncateRequest {
        shard: 1,
        term: 1,
        head_entry_id: EntryId {
            term: 1,
            offset: INVALID_OFFSET,
            ..EntryId::default()
        }
        .into(),
        ..TruncateRequest::default()
    }
    .encode_to_vec();
    let truncate = TruncateRequestView::decode_view(&truncate).unwrap();
    follower.truncate(&truncate).await.unwrap();
    let (sender, _inbox) = inbox::<Letter>();
    let streams = Streams::new(CoreId(0), vec![sender]);
    let head = Open {
        method: find(Port::Internal, "/replication.OxiaLogReplication/Replicate").unwrap(),
        shard: 1,
        term: Some(1),
        metadata: HeaderMap::new(),
        deadline: None,
    };
    let (caller, end) = streams.open_here(head, None);
    let replicating = {
        let follower = Rc::clone(&follower);
        sd.runtime()
            .spawn(async move { follower.append_entries(end, 1).await })
    };
    let mut entry = write_entry(0, puts(vec![put("k", "v")]));
    entry.term = 1;
    let append = Append {
        term: 1,
        entry: entry.into(),
        commit_offset: INVALID_OFFSET,
        ..Append::default()
    };
    caller.credit().await;
    caller.send(Bytes::from(append.encode_to_vec()));
    assert!(matches!(caller.next().await, ToCaller::Message(_)));
    drop(caller);
    let _ = replicating.await;
    follower
}

async fn lead(env: &Env, shard: i64, term: i64, key_sorting: Option<Encoder>) -> Rc<Sd> {
    let sd = env.shard(shard);
    let config = TermConfig {
        key_sorting,
        notifications_enabled: true,
        ..TermConfig::default()
    };
    let leader = sd
        .get_or_create_leader(NAMESPACE, config.key_sorting)
        .await
        .unwrap();
    leader.new_term(term, Some(&config)).await.unwrap();
    let leadership = Leadership {
        term,
        replication_factor: 1,
        ..Leadership::default()
    };
    leader.become_leader(&leadership, pending()).await.unwrap();
    sd
}

pub type Sd = ShardDirector<SimFs, ReplicationRpcProvider>;

pub struct Env {
    pub fs: SimFs,
    pub director: Rc<ShardsDirector<SimFs, ReplicationRpcProvider>>,
    pub assignments: Rc<Leaders>,
}

impl Env {
    /// The director of `shard`, which the core runs.
    pub fn shard(&self, shard: i64) -> Rc<Sd> {
        Rc::new(self.director.new_shard(shard, Box::new(NoTable)))
    }
}

/// Runs `test` on compio, on the director
/// of a core.
pub fn simulate(test: impl AsyncFn(Env) + Sync) {
    let test = &test;
    oxia_db::tests::logged_test(|runtime| async move { test(Env::new(runtime)).await });
}

/// Runs `test` once on compio, for a test
/// that keeps what it finds across runs.
pub fn simulate_once(test: impl AsyncFnOnce(Env)) {
    oxia_db::tests::logged(|| {
        oxia_rt::Runtime::block_on_compio(async move |runtime| test(Env::new(runtime)).await)
            .expect("compio starts")
    });
}

impl Env {
    /// The director of a core, on a new simulated filesystem.
    fn new(runtime: Runtime) -> Self {
        let fs = SimFs::new();
        let assignments = Rc::new(Leaders::default());
        let director = new_director(fs.clone(), runtime, Path::new(""), assignments.clone());
        Env {
            fs,
            director,
            assignments,
        }
    }
}

/// The director of a core, whose stores and logs are in `dir` of `fs`.
fn new_director<F: Fs + Clone + 'static>(
    fs: F,
    runtime: Runtime,
    dir: &Path,
    assignments: Rc<Leaders>,
) -> Rc<ShardsDirector<F, ReplicationRpcProvider>> {
    let kv = Rc::new(kvstore::Factory::new(
        StoreEnv::new(fs.clone(), runtime.clone()),
        FactoryOptions {
            data_dir: dir.join("data"),
            cache_size_mb: 1,
            use_wal: false,
            sync_data: false,
        },
    ));
    let wal = wal::Factory::new(
        fs,
        runtime.clone(),
        wal::FactoryOptions {
            base_dir: dir.join("wal"),
            ..wal::FactoryOptions::default()
        },
    );
    let rpc = ReplicationRpcProvider::new(runtime.clone(), None, String::new);
    ShardsDirector::new(runtime, kv, wal, rpc, assignments)
}

/// The leaders that the clients are told of, which a test sets.
#[derive(Debug, Default)]
pub struct Leaders(RefCell<HashMap<i64, Vec<u8>>>);

impl Leaders {
    /// Names `leader` the leader of `shard`.
    pub fn set(&self, shard: i64, leader: &[u8]) {
        self.0.borrow_mut().insert(shard, leader.to_vec());
    }
}

impl LeaderLookup for Leaders {
    fn leader(&self, shard: i64) -> Option<Vec<u8>> {
        self.0.borrow().get(&shard).cloned()
    }
}

/// The entry of a shard that no table keeps.
#[derive(Debug)]
pub struct NoTable;

impl TableEntry for NoTable {
    fn leave(self: Box<Self>) {}
}
