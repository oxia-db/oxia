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

//! The tests of the two paths of the changes of a shard, that of the coordinator and that of the
//! leaders on other servers: which goes first, and what that ends.

use std::pin::pin;

use oxia_ds_db::INVALID_OFFSET;
use oxia_ds_db::tests::poll_now;
use oxia_stream::LocalClient;

use crate::director::tests::simulate;
use crate::error::ShardError;
use crate::tests::called;
use crate::{Role, ShardControl};

/// A new term that the shard refuses, and one that is repeated, as its answer was lost, end no stream
/// that waits: it can be of the leader of the term.
#[compio::test]
async fn a_term_that_does_not_rise_ends_no_stream() {
    for term in [1, 2] {
        simulate(async |env| {
            let sd = env.shard(1);
            sd.new_term(Some(2), None).await.unwrap();
            let mut fencing = called(&sd, async move |sd| sd.new_term(Some(term), None).await);
            assert!(poll_now(&mut fencing).is_pending());
            let (_leader, requests, replies) = LocalClient::open(1);
            let stream = sd.append_until_end(2, None, requests, replies);
            let mut stream = pin!(stream);
            assert!(poll_now(stream.as_mut()).is_pending());
            assert_eq!(fencing.await.is_ok(), term == 2);
            // It has its turn now, which it takes as it is polled
            assert!(poll_now(stream.as_mut()).is_pending());
            let err = sd.truncate_after(2, INVALID_OFFSET).await.unwrap_err();
            assert!(matches!(err, ShardError::StreamAlreadyOpen), "{err}");
            assert!(poll_now(stream.as_mut()).is_pending());
            sd.close().await;
        })
        .await;
    }
}

/// What the coordinator asks for waits for what a leader asked for before, also a term that is repeated:
/// the shard follows, and is then fenced again.
#[compio::test]
async fn the_coordinator_waits_for_a_leader_that_came_before() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.new_term(Some(2), None).await.unwrap();
        let mut truncating = called(&sd, async |sd| sd.truncate_after(2, INVALID_OFFSET).await);
        assert!(poll_now(&mut truncating).is_pending());
        let mut fencing = called(&sd, async |sd| sd.new_term(Some(2), None).await);
        assert!(poll_now(&mut fencing).is_pending());
        fencing.await.unwrap();
        truncating.await.unwrap();
        assert_eq!(
            (sd.settled_role().await, sd.term().await),
            (Role::Fenced, 2)
        );
        sd.close().await;
    })
    .await;
}

/// The change that the files open for is the one that hears why they don't, though one of the
/// coordinator came meanwhile, which then opens them.
#[compio::test]
async fn the_change_that_opens_the_files_hears_why_they_do_not_open() {
    simulate(async |env| {
        let sd = env.shard(1);
        env.fs.fail_at(1);
        let mut truncating = called(&sd, async |sd| sd.truncate_after(1, INVALID_OFFSET).await);
        assert!(poll_now(&mut truncating).is_pending());
        // The open is under way
        oxia_rt::yield_now().await;
        let mut fencing = called(&sd, async |sd| sd.new_term(Some(1), None).await);
        assert!(poll_now(&mut fencing).is_pending());
        let err = truncating.await.unwrap_err();
        assert!(err.to_string().contains("simulated failure"), "{err}");
        fencing.await.unwrap();
        sd.close().await;
    })
    .await;
}

/// A change that comes before a later term has its turn before it, as in Go, whether that term then fails to
/// be stored or not. After the failure, the shard stays in its term, and takes the next change of it.
#[compio::test]
async fn a_change_has_its_turn_before_a_later_term_that_fails() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.new_term(Some(1), None).await.unwrap();
        let mut truncating = called(&sd, async |sd| sd.truncate_after(1, INVALID_OFFSET).await);
        assert!(poll_now(&mut truncating).is_pending());
        let mut fencing = called(&sd, async |sd| sd.new_term(Some(2), None).await);
        // Nothing of the truncation of an empty log needs this disk
        env.fs.fail_at(1);
        assert!(poll_now(&mut fencing).is_pending());
        assert_eq!(truncating.await.unwrap(), INVALID_OFFSET);
        let err = fencing.await.unwrap_err();
        assert!(err.to_string().contains("simulated failure"), "{err}");
        env.fs.stop_failing();
        assert_eq!(
            (sd.settled_role().await, sd.term().await),
            (Role::Fenced, 1)
        );
        sd.truncate_after(1, INVALID_OFFSET).await.unwrap();
        sd.close().await;
    })
    .await;
}
