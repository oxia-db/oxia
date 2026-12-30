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

//! The tests of what a shard shows, before its files open, and of what its states refuse.

use oxia_ds_db::INVALID_OFFSET;
use oxia_stream::LocalClient;

use crate::director::tests::{Env, simulate};
use crate::shard::*;
use crate::{Leadership, NewFollower, ShardControl, ShardReplication};

/// A shard whose files aren't open has no member here.
#[compio::test]
async fn a_shard_whose_files_are_closed_has_no_member() {
    let env = Env::new();
    let sd = env.shard(1);
    assert_eq!(sd.role(), Role::NotMember);
    let err = sd.get_status().await.unwrap_err();
    assert!(matches!(err, ShardError::NotMember), "{err}");
    let err = sd.reading().await.unwrap_err();
    let role = Role::NotMember;
    assert!(
        matches!(err, ShardError::NotLeader { role: r } if r == role),
        "{err}"
    );
}

/// A state refuses the calls that the shard does itself, the deletion and the snapshot, in every role, and all
/// but a leader refuse those that only a leader takes. So whoever calls a state past the shard gets a refusal,
/// and no half of a change.
#[compio::test]
async fn a_state_refuses_the_calls_that_it_does_not_take() {
    simulate(async |env| {
        for expected in [Role::NotMember, Role::Fenced, Role::Follower, Role::Leader] {
            let sd = env.shard(1);
            sd.open(None).await.unwrap();
            if expected != Role::NotMember {
                sd.new_term(Some(1), None).await.unwrap();
            }
            match expected {
                Role::Follower => {
                    sd.truncate_after(1, INVALID_OFFSET).await.unwrap();
                }
                Role::Leader => {
                    let leadership = Leadership {
                        term: 1,
                        replication_factor: 1,
                        ..Leadership::default()
                    };
                    sd.lead(leadership).await.unwrap();
                }
                _ => {}
            }
            let state = sd.current().unwrap();
            assert_eq!(state.role(), expected);

            let err = state.delete(1).await.unwrap_err();
            let refused = matches!(err, ShardError::RoleInvalid { role } if role == expected);
            assert!(refused, "{expected:?}: {err}");
            let (_leader, requests, replies) = LocalClient::open(1);
            let err = state.install_snapshot(1, None, requests, replies).await;
            let err = err.unwrap_err();
            assert!(matches!(err, ShardError::NotMember), "{expected:?}: {err}");
            if expected != Role::Leader {
                for err in [
                    state.add_follower(NewFollower::default()).await,
                    state.remove_observer(1, "f1", 1).await,
                ] {
                    let err = err.unwrap_err();
                    let refused = matches!(err, ShardError::NotLeader { role } if role == expected);
                    assert!(refused, "{expected:?}: {err}");
                }
            }
            sd.close().await;
        }
    })
    .await;
}

/// A shard without a term that a change has closed isn't one whose files were never open: it still tells how far its
/// log is, as while the change runs. If the change panicked, nobody opens the files a second time, beside those that
/// it had.
#[compio::test]
async fn a_member_without_a_term_that_a_change_closed_does_not_open_again() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.open(None).await.unwrap();
        let storage = sd.current().unwrap().close().await.unwrap();
        let status = sd.get_status().await.unwrap();
        assert_eq!((status.role, status.term), (Role::NotMember, INVALID_TERM));
        for _ in 0..2 {
            let err = sd.new_term(Some(1), None).await.unwrap_err();
            assert!(matches!(err, ShardError::Closed), "{err}");
        }
        storage.close().await.unwrap();
        sd.close().await;
    })
    .await;
}
