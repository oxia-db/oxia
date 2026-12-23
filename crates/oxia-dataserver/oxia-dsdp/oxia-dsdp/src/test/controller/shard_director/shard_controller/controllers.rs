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

//! The tests of the controller of a shard: its opening, its switch between a
//! leader and a follower, and the calls that it serves.

use std::cell::Cell;
use std::future::pending;
use std::path::Path;
use std::rc::Rc;

use oxia_db::read_checkpoint;
use oxia_db::tests::{put, puts};
use oxia_error::{ProtocolError, Status};
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::ListRequestView;
use oxia_wal::INVALID_OFFSET;

use super::fixtures::{
    INVALID_NAMESPACE, NAMESPACE, follow_with_entry, lead, simulate, simulate_once,
};
use crate::controller::follow::follower_controller::FollowerError;
use crate::controller::lead::leader_controller::LeaderError;
use crate::controller::shard_director::director_error::DirectorError;
use crate::controller::term::{Leadership, Role};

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
        let kv = &env.director.shared.kv_factory;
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
            "ShardController { shard: 1, closed: false, .. }"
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
