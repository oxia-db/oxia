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

//! The tests of the close of the shard.

use std::pin::pin;

use super::fixtures::simulate;
use super::requests::{become_leader, become_leader_request, new_term, write};
use crate::error::ShardError;
use crate::shard::{ShardRole, ShardState};
use crate::{Role, Shard};
use oxia_db::INVALID_TERM;
use oxia_db::tests::poll_now;
use oxia_rt::yield_now;
use std::time::Duration;

/// The close waits for the reads in progress, which hold the database.
#[test]
fn test_leader_controller_close_waits_for_the_reads() {
    simulate(async |env| {
        let lc = env.open().await;
        let db = lc.db().await.unwrap();
        let closed = oxia_rt::timeout(Duration::from_millis(50), lc.close());
        assert!(closed.await.is_err(), "closed under a read");
        drop(db);
        lc.close().await.unwrap();
    });
}

/// A member that starts to lead as its shard closes hears that it is closed, whenever that is, though
/// its quorum ends first, and drops the entry that it waits for.
#[test]
fn test_leader_controller_become_leader_hears_that_the_shard_closes() {
    for turns in 0..10 {
        simulate(async move |env| {
            env.append_writes(0..1).await;
            let (state, fenced) =
                ShardState::new_term(env.open_files().await.into(), 2, None).await;
            fenced.unwrap();
            let state = state.unwrap();
            let shard_ctx = state.replica().env().ctx.clone();
            let ctx = shard_ctx.child_token();
            // No other member holds its entries
            let leadership = become_leader_request(2, 2);
            let mut leading = pin!(state.become_leader(&leadership, &ctx));
            for _ in 0..turns {
                assert!(poll_now(leading.as_mut()).is_pending());
                yield_now().await;
            }
            assert!(poll_now(leading.as_mut()).is_pending());
            shard_ctx.cancel();
            yield_now().await;
            let (state, led) = leading.await;
            let err = led.unwrap_err();
            assert!(matches!(err, ShardError::Closed), "{turns}: {err}");
            state.unwrap().stop().await.close().await.unwrap();
        });
    }
}

/// A closed leader rejects the calls of the election, as Go's
/// `ErrResourceUnavailable`.
#[test]
fn test_leader_controller_new_term_and_become_leader_fail_when_closed() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        lc.close().await.unwrap();
        assert_eq!(lc.role().await, Role::NotMember);
        let err = new_term(&lc, 2).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        assert_eq!(err.to_string(), "oxia: resource unavailable");
        let err = become_leader(&lc, 1, 1, &[]).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        let err = write(&lc, "a").await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
    });
}

#[test]
fn test_leader_controller_closed() {
    simulate(async |env| {
        let lc = env.open().await;
        assert_eq!(lc.term().await, INVALID_TERM);
        assert_eq!(lc.role().await, Role::NotMember);
        lc.close().await.unwrap();

        let err = new_term(&lc, 2).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        let err = become_leader(&lc, 2, 1, &[]).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
    });
}
