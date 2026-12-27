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

use oxia_db::tests::poll_now;
use oxia_db::{INVALID_OFFSET, INVALID_TERM};
use oxia_stream::LocalClient;

use crate::director::tests::{INVALID_NAMESPACE, NAMESPACE, simulate};
use crate::error::ShardError;
use crate::{Role, ShardControl, ShardReplication};

/// A stream of a leader that doesn't say its term, which comes while the shard is fenced in a later
/// term, is of an earlier leader: it ends. One that comes after the answer is taken, as it can be of
/// the new leader.
#[compio::test]
async fn a_stream_without_a_term_ends_with_the_term_that_it_came_in() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.new_term(NAMESPACE, Some(1), None).await.unwrap();
        let mut fencing = pin!(sd.new_term(NAMESPACE, Some(2), None));
        assert!(poll_now(fencing.as_mut()).is_pending());
        // The change is under way
        oxia_rt::yield_now().await;
        let (_deposed, requests, replies) = LocalClient::open(1);
        let stream = sd.append_entries(NAMESPACE, INVALID_TERM, None, requests, replies);
        let mut stream = pin!(stream);
        assert!(poll_now(stream.as_mut()).is_pending());
        fencing.await.unwrap();
        let err = stream.await.unwrap_err();
        assert!(matches!(err, ShardError::StreamEnded), "{err}");

        let (_leader, requests, replies) = LocalClient::open(1);
        let stream = sd.append_entries(NAMESPACE, INVALID_TERM, None, requests, replies);
        let mut stream = pin!(stream);
        assert!(poll_now(stream.as_mut()).is_pending());
        let err = sd.truncate(NAMESPACE, 2, INVALID_OFFSET).await.unwrap_err();
        assert!(matches!(err, ShardError::StreamAlreadyOpen), "{err}");
        assert!(poll_now(stream.as_mut()).is_pending());
        sd.close().await.unwrap();
    })
    .await;
}

/// A new term that the shard refuses, and one that is repeated, as its answer was lost, end no stream
/// that waits: it can be of the leader of the term.
#[compio::test]
async fn a_term_that_does_not_rise_ends_no_stream() {
    for term in [1, 2] {
        simulate(async |env| {
            let sd = env.shard(1);
            sd.new_term(NAMESPACE, Some(2), None).await.unwrap();
            let mut fencing = pin!(sd.new_term(NAMESPACE, Some(term), None));
            assert!(poll_now(fencing.as_mut()).is_pending());
            let (_leader, requests, replies) = LocalClient::open(1);
            let stream = sd.append_entries(NAMESPACE, INVALID_TERM, None, requests, replies);
            let mut stream = pin!(stream);
            assert!(poll_now(stream.as_mut()).is_pending());
            assert_eq!(fencing.await.is_ok(), term == 2);
            let err = sd.truncate(NAMESPACE, 2, INVALID_OFFSET).await.unwrap_err();
            assert!(matches!(err, ShardError::StreamAlreadyOpen), "{err}");
            assert!(poll_now(stream.as_mut()).is_pending());
            sd.close().await.unwrap();
        })
        .await;
    }
}

/// What the coordinator asks for goes ahead of what a leader asked for before: the shard is fenced
/// again, and then follows.
#[compio::test]
async fn the_coordinator_goes_ahead_of_a_leader() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.new_term(NAMESPACE, Some(2), None).await.unwrap();
        let mut truncating = pin!(sd.truncate(NAMESPACE, 2, INVALID_OFFSET));
        assert!(poll_now(truncating.as_mut()).is_pending());
        let mut fencing = pin!(sd.new_term(NAMESPACE, Some(2), None));
        assert!(poll_now(fencing.as_mut()).is_pending());
        fencing.await.unwrap();
        truncating.await.unwrap();
        assert_eq!(
            (sd.settled_role().await, sd.term().await),
            (Role::Follower, 2)
        );
        sd.close().await.unwrap();
    })
    .await;
}

/// The change that the files open for is the one that hears why they don't, though one of the
/// coordinator came meanwhile, which then opens them.
#[compio::test]
async fn the_change_that_opens_the_files_hears_why_they_do_not_open() {
    simulate(async |env| {
        let sd = env.shard(1);
        let mut truncating = pin!(sd.truncate(INVALID_NAMESPACE, 1, INVALID_OFFSET));
        assert!(poll_now(truncating.as_mut()).is_pending());
        // The open is under way
        oxia_rt::yield_now().await;
        let mut fencing = pin!(sd.new_term(NAMESPACE, Some(1), None));
        assert!(poll_now(fencing.as_mut()).is_pending());
        let err = truncating.await.unwrap_err();
        assert!(err.to_string().contains("invalid path"), "{err}");
        fencing.await.unwrap();
        sd.close().await.unwrap();
    })
    .await;
}
