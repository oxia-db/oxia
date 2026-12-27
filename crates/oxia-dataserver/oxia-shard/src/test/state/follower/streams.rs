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

//! The tests of the streams that a leader opens one after another.

use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;

use buffa::Message;
use oxia_async::Promise;
use oxia_db::kvstore::tests::DirFs;
use oxia_db::tests::poll_now;
use oxia_db::{Database, INVALID_OFFSET};
use oxia_proto::replication::Ack;
use oxia_rt::yield_now;
use oxia_stream::LocalClient;

use super::fixtures::*;
use crate::change::Stream;
use crate::context::ShardContext;
use crate::error::ShardError;
use crate::replication::tests::FakeReplicationProvider;
use crate::state::ShardState;
use crate::state::follower::Follower;
use crate::storage::log::LogReader;

type Following = Follower<DirFs>;
type Context = ShardContext<DirFs, FakeReplicationProvider>;

/// A follower in term 1, and what reads its log.
async fn follower(env: &Env) -> (Rc<Context>, Following, LogReader) {
    let (shard_ctx, files) = env.open_files().await;
    let state = ShardState::new(&shard_ctx, files);
    let (state, fenced) = state.new_term(&shard_ctx, Some(1), None).await;
    fenced.unwrap();
    let files = state.unwrap().stop().await;
    let reader = files.0.reader().clone();
    let follower = Follower::new(&shard_ctx, files, None);
    (shard_ctx, follower, reader)
}

/// The next stream of the leader, and the leader's end of it.
fn stream() -> (LocalClient, Stream) {
    let (leader, requests, replies) = LocalClient::open(16);
    (leader, Stream { requests, replies })
}

async fn send(leader: &LocalClient, offset: i64) {
    let append = add_request(1, offset, &[("a", "v")], INVALID_OFFSET);
    leader.send(append.encode_to_vec()).await;
}

async fn ack(leader: &LocalClient) -> i64 {
    let ack = leader.next().await.expect("an ack");
    Ack::decode_from_slice(&ack).unwrap().offset
}

fn ended(end: &mut Promise<Result<(), ShardError>>) -> Option<Result<(), ShardError>> {
    match poll_now(end) {
        Poll::Ready(ended) => Some(ended.unwrap()),
        Poll::Pending => None,
    }
}

async fn close(follower: Following) {
    let (log, db, _) = follower.stop().await;
    // A test may have closed it
    let _ = log.close().await;
    db.close().await.unwrap();
}

/// The next stream ends the one before at once, and is served once the entries in flight are
/// durable: the leader, which sends them again, then gets their acks.
#[compio::test]
async fn the_next_stream_waits_for_the_entries_in_flight() {
    simulate(async |env| {
        let (shard_ctx, follower, reader) = follower(&env).await;
        let (first, requests) = stream();
        let (follower, mut first_end) = follower.follow(&shard_ctx, requests).await;
        for offset in 0..3 {
            send(&first, offset).await;
        }
        while reader.next_offset() < 3 {
            yield_now().await;
        }
        assert_eq!(reader.durable_offset(), INVALID_OFFSET);

        let (next, requests) = stream();
        for offset in 0..4 {
            send(&next, offset).await;
        }
        let mut following = pin!(follower.follow(&shard_ctx, requests));
        assert!(poll_now(following.as_mut()).is_pending());
        let (follower, mut next_end) = following.await;
        assert!(matches!(
            ended(&mut first_end),
            Some(Err(ShardError::StreamEnded))
        ));
        assert_eq!((reader.durable_offset(), reader.next_offset()), (2, 3));
        assert!(follower.is_streaming());
        for offset in 0..4 {
            assert_eq!(ack(&next).await, offset);
        }
        assert!(ended(&mut next_end).is_none());
        close(follower).await;
        assert!(matches!(
            ended(&mut next_end),
            Some(Err(ShardError::StreamEnded))
        ));
    })
    .await;
}

/// A stream that the leader closes ends at once too, whatever is in flight of it: it isn't open any
/// more, and the next one still waits for its entries.
#[compio::test]
async fn a_stream_ends_before_its_last_entries_are_durable() {
    simulate(async |env| {
        let (shard_ctx, follower, reader) = follower(&env).await;
        let (first, requests) = stream();
        let (follower, first_end) = follower.follow(&shard_ctx, requests).await;
        send(&first, 0).await;
        first.finish().await;
        first_end.await.unwrap().unwrap();
        assert!(!follower.is_streaming());
        assert_eq!(reader.next_offset(), 1);

        let (next, requests) = stream();
        let (follower, _next_end) = follower.follow(&shard_ctx, requests).await;
        assert_eq!(reader.durable_offset(), 0);
        send(&next, 1).await;
        assert_eq!(ack(&next).await, 1);
        close(follower).await;
    })
    .await;
}

/// An append that fails ends the stream that brought the entry, and not the next one, which goes on
/// from where the log ends.
#[compio::test]
async fn a_failed_append_does_not_end_the_next_stream() {
    simulate(async |env| {
        let (shard_ctx, follower, reader) = follower(&env).await;
        let (first, requests) = stream();
        let (follower, first_end) = follower.follow(&shard_ctx, requests).await;
        // The log takes no more entries
        reader.wal().clone().close().await.unwrap();
        send(&first, 0).await;
        first_end.await.unwrap().unwrap_err();
        let (_next, requests) = stream();
        let (follower, mut next_end) = follower.follow(&shard_ctx, requests).await;
        for _ in 0..10 {
            yield_now().await;
        }
        assert!(ended(&mut next_end).is_none());
        assert!(follower.is_streaming());
        close(follower).await;
    })
    .await;
}
