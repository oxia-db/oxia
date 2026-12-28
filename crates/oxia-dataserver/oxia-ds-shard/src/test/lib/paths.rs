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
use std::task::Poll;

use oxia_ds_db::tests::{poll_now, put, puts};
use oxia_ds_db::{INVALID_OFFSET, INVALID_TERM};
use oxia_stream::LocalClient;

use crate::director::tests::{lead, simulate};
use crate::error::ShardError;
use crate::{Role, ShardControl, ShardReplication};

/// A stream of a leader that doesn't say its term, which comes while the shard is fenced in a later
/// term, is of an earlier leader: it ends. One that comes after the answer is taken, as it can be of
/// the new leader.
#[compio::test]
async fn a_stream_without_a_term_ends_with_the_term_that_it_came_in() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.new_term(Some(1), None).await.unwrap();
        let mut fencing = pin!(sd.new_term(Some(2), None));
        assert!(poll_now(fencing.as_mut()).is_pending());
        let (_deposed, requests, replies) = LocalClient::open(1);
        let stream = sd.append_until_end(INVALID_TERM, None, requests, replies);
        let mut stream = pin!(stream);
        assert!(poll_now(stream.as_mut()).is_pending());
        fencing.await.unwrap();
        let err = stream.await.unwrap_err();
        assert!(matches!(err, ShardError::StreamEnded), "{err}");

        let (_leader, requests, replies) = LocalClient::open(1);
        let stream = sd.append_until_end(INVALID_TERM, None, requests, replies);
        let mut stream = pin!(stream);
        assert!(poll_now(stream.as_mut()).is_pending());
        let err = sd.truncate(2, INVALID_OFFSET).await.unwrap_err();
        assert!(matches!(err, ShardError::StreamAlreadyOpen), "{err}");
        assert!(poll_now(stream.as_mut()).is_pending());
        sd.close().await;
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
            sd.new_term(Some(2), None).await.unwrap();
            let mut fencing = pin!(sd.new_term(Some(term), None));
            assert!(poll_now(fencing.as_mut()).is_pending());
            let (_leader, requests, replies) = LocalClient::open(1);
            let stream = sd.append_until_end(INVALID_TERM, None, requests, replies);
            let mut stream = pin!(stream);
            assert!(poll_now(stream.as_mut()).is_pending());
            assert_eq!(fencing.await.is_ok(), term == 2);
            // It has its turn now, which it takes as it is polled
            assert!(poll_now(stream.as_mut()).is_pending());
            let err = sd.truncate(2, INVALID_OFFSET).await.unwrap_err();
            assert!(matches!(err, ShardError::StreamAlreadyOpen), "{err}");
            assert!(poll_now(stream.as_mut()).is_pending());
            sd.close().await;
        })
        .await;
    }
}

/// A leader calls the shard only once the coordinator has the answer to its term. So a stream without a term
/// that comes before that is of an earlier leader, and ends, even while the shard reads the head of its log,
/// from the disk here, for the answer.
#[compio::test]
async fn a_stream_without_a_term_that_comes_before_the_answer_ends() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        // The open of the log reads its end into the buffer, which has no room for the whole entry
        let value = "v".repeat(20 << 20);
        sd.write_and_wait(puts(vec![put("a", &value)]))
            .await
            .unwrap();
        sd.close().await;
        let sd = env.shard(1);
        sd.open(None).await.unwrap();

        let mut fencing = pin!(sd.new_term(Some(2), None));
        let mut streams = Vec::new();
        let fenced = loop {
            if let Poll::Ready(fenced) = poll_now(fencing.as_mut()) {
                break fenced;
            }
            let (leader, requests, replies) = LocalClient::open(1);
            let sd = sd.clone();
            let stream = async move {
                sd.append_until_end(INVALID_TERM, None, requests, replies)
                    .await
            };
            streams.push((leader, oxia_rt::spawn(stream)));
            oxia_rt::yield_now().await;
        };
        assert_eq!(fenced.unwrap().head_entry_id.offset, 0);
        sd.truncate(2, 0).await.unwrap();
        for (_leader, stream) in streams {
            let err = stream.await.unwrap().unwrap_err();
            assert!(matches!(err, ShardError::StreamEnded), "{err}");
        }
        sd.close().await;
    })
    .await;
}

/// What the coordinator asks for waits for what a leader asked for before, also a term that is repeated:
/// the shard follows, and is then fenced again.
#[compio::test]
async fn the_coordinator_waits_for_a_leader_that_came_before() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.new_term(Some(2), None).await.unwrap();
        let mut truncating = pin!(sd.truncate(2, INVALID_OFFSET));
        assert!(poll_now(truncating.as_mut()).is_pending());
        let mut fencing = pin!(sd.new_term(Some(2), None));
        assert!(poll_now(fencing.as_mut()).is_pending());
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
        let mut truncating = pin!(sd.truncate(1, INVALID_OFFSET));
        assert!(poll_now(truncating.as_mut()).is_pending());
        // The open is under way
        oxia_rt::yield_now().await;
        let mut fencing = pin!(sd.new_term(Some(1), None));
        assert!(poll_now(fencing.as_mut()).is_pending());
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
        let mut truncating = pin!(sd.truncate(1, INVALID_OFFSET));
        assert!(poll_now(truncating.as_mut()).is_pending());
        let mut fencing = pin!(sd.new_term(Some(2), None));
        // Nothing of the truncation of an empty log needs this disk
        env.fs.fail_at(1);
        assert!(poll_now(fencing.as_mut()).is_pending());
        assert_eq!(truncating.await.unwrap(), INVALID_OFFSET);
        let err = fencing.await.unwrap_err();
        assert!(err.to_string().contains("simulated failure"), "{err}");
        env.fs.stop_failing();
        assert_eq!(
            (sd.settled_role().await, sd.term().await),
            (Role::Fenced, 1)
        );
        sd.truncate(1, INVALID_OFFSET).await.unwrap();
        sd.close().await;
    })
    .await;
}
