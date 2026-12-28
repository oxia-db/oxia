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

use crate::ShardWriter;
use std::cell::Cell;
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;

use futures_util::StreamExt;
use oxia_ds_db::tests::{poll_now, put, puts};

use super::*;
use crate::director::tests::{Env, NAMESPACE, Sd, lead, simulate};
use crate::{Leadership, Role, ShardControl, ShardDirector, ShardReplication};

/// `n` writes of a record each.
fn writes(n: usize) -> impl Stream<Item = Result<WriteRequest, ShardError>> {
    stream::iter((0..n).map(|i| Ok(puts(vec![put(format!("k{i}"), "v")]))))
}

/// A shard that leads, and has no follower: no write is committed.
async fn lead_without_a_majority(env: &Env) -> Sd {
    let sd = env.director.get_or_create(1, NAMESPACE).unwrap();
    sd.new_term(Some(1), None).await.unwrap();
    let leadership = Leadership {
        term: 1,
        replication_factor: 2,
        ..Leadership::default()
    };
    sd.lead(leadership).await.unwrap();
    sd
}

/// The responses come in the order of the writes, and the stream ends after the last.
#[compio::test]
async fn it_answers_the_writes_in_their_order() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        let versions = sd.write_stream(writes(5));
        let versions = versions.map_ok(|response| response.puts[0].version.version_id);
        let versions: Vec<_> = versions.try_collect().await.unwrap();
        assert_eq!(versions, [0, 1, 2, 3, 4]);
        assert!(pin!(sd.write_stream(writes(0))).next().await.is_none());
        sd.close().await;
    })
    .await;
}

/// Five streams have more writes in work than a term has room for. A write that waits for room is
/// taken once, though its stream gives responses meanwhile.
#[compio::test]
async fn it_takes_a_write_that_waits_for_room_once() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        let count = 3 * MAX_WRITE_STREAM_PENDING_WRITES;
        let stream = async || -> Vec<i64> {
            let versions = sd.write_stream(writes(count));
            let versions = versions.map_ok(|response| response.puts[0].version.version_id);
            versions.try_collect().await.unwrap()
        };
        let (a, b, c, d, e) = tokio::join!(stream(), stream(), stream(), stream(), stream());
        let all = [a, b, c, d, e];
        assert!(all.iter().all(|versions| versions.is_sorted()));
        let mut all = all.concat();
        all.sort_unstable();
        let total = i64::try_from(5 * count).unwrap();
        assert!(all.into_iter().eq(0..total));
        assert_eq!(sd.applied_offset().await, total - 1);
        sd.close().await;
    })
    .await;
}

/// It gives way to the other tasks after 64 writes, though the client has more of them ready, and there
/// are responses to give.
#[compio::test]
async fn it_gives_way_between_the_writes() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        let count = 4 * MAX_WRITE_STREAM_PENDING_WRITES;
        let taken = Cell::new(0);
        let requests = writes(count).inspect(|_| taken.set(taken.get() + 1));
        let mut stream = pin!(sd.write_stream(requests));
        let (mut given, mut before) = (0, 0);
        while given < count {
            match poll_now(pin!(stream.next())) {
                Poll::Ready(response) => {
                    response.unwrap().unwrap();
                    given += 1;
                }
                Poll::Pending => {
                    // One more is taken, and waits for its turn
                    assert!(taken.get() - before <= 65, "{} {before}", taken.get());
                    before = taken.get();
                    oxia_rt::yield_now().await;
                }
            }
        }
        sd.close().await;
    })
    .await;
}

/// It ends with the first error of the requests, or as the shard doesn't lead, with nothing after it.
#[compio::test]
async fn it_ends_with_the_first_error() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        let refused = writes(0).chain(stream::iter([Err(ShardError::SessionNotFound)]));
        let mut stream = pin!(sd.write_stream(refused.chain(writes(1))));
        let ended = stream.next().await;
        assert!(
            matches!(ended, Some(Err(ShardError::SessionNotFound))),
            "{ended:?}"
        );
        assert!(stream.next().await.is_none());

        sd.new_term(Some(2), None).await.unwrap();
        let mut stream = pin!(sd.write_stream(writes(1)));
        let ended = stream.next().await;
        assert!(
            matches!(ended, Some(Err(ShardError::NotLeader { .. }))),
            "{ended:?}"
        );
        assert!(stream.next().await.is_none());
        sd.close().await;
    })
    .await;
}

/// An error of the requests ends it at once, before the responses that wait for a majority.
#[compio::test]
async fn it_ends_with_an_error_before_the_responses_that_wait() {
    simulate(async |env| {
        let sd = lead_without_a_majority(&env).await;
        let requests = writes(3).chain(stream::iter([Err(ShardError::SessionNotFound)]));
        let mut stream = pin!(sd.write_stream(requests));
        let ended = oxia_rt::timeout(Duration::from_secs(10), stream.next()).await;
        let ended = ended.expect("it waits for no response");
        assert!(
            matches!(ended, Some(Err(ShardError::SessionNotFound))),
            "{ended:?}"
        );
        sd.close().await;
    })
    .await;
}

/// The writes that the shard took go on without the stream.
#[compio::test]
async fn it_leaves_its_writes_to_the_shard_as_it_is_dropped() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        {
            let mut stream = pin!(sd.write_stream(writes(5).chain(stream::pending())));
            assert!(poll_now(stream.next()).is_pending());
        }
        while sd.applied_offset().await < 4 {
            oxia_rt::sleep(Duration::from_millis(1)).await;
        }
        sd.close().await;
    })
    .await;
}

/// The shard takes the writes before the first has its response, up to the limit. The stream ends as
/// the shard follows another leader, though a majority doesn't hold its writes.
#[compio::test]
async fn it_takes_the_writes_up_to_the_limit() {
    simulate(async |env| {
        let sd = lead_without_a_majority(&env).await;
        let total = MAX_WRITE_STREAM_PENDING_WRITES + 100;
        let mut stream = pin!(sd.write_stream(writes(total)));
        let last = i64::try_from(MAX_WRITE_STREAM_PENDING_WRITES).unwrap() - 1;
        let head = async || sd.get_status().await.unwrap().head_offset;
        while head().await < last {
            assert!(poll_now(stream.next()).is_pending());
            oxia_rt::yield_now().await;
        }
        for _ in 0..100 {
            assert!(poll_now(stream.next()).is_pending());
            oxia_rt::yield_now().await;
        }
        assert_eq!(head().await, last);

        sd.new_term(Some(2), None).await.unwrap();
        sd.truncate(2, last).await.unwrap();
        let ended = stream.next().await;
        let role = Role::Leader;
        assert!(
            matches!(&ended, Some(Err(ShardError::NotLeader { role: r })) if *r == role),
            "{ended:?}"
        );
        assert!(stream.next().await.is_none());
        sd.close().await;
    })
    .await;
}

/// The term ends it after the responses to the writes that it applied, though the client reads them only
/// then: it would make them again otherwise. It takes no more.
#[compio::test]
async fn it_answers_the_writes_that_the_term_applied_before_it_ends() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        let mut stream = pin!(sd.write_stream(writes(3).chain(stream::pending())));
        assert!(poll_now(stream.next()).is_pending());
        while sd.applied_offset().await < 2 {
            oxia_rt::sleep(Duration::from_millis(1)).await;
        }
        sd.new_term(Some(2), None).await.unwrap();
        for version in 0..3 {
            let response = stream.next().await.unwrap().unwrap();
            assert_eq!(response.puts[0].version.version_id, version);
        }
        let ended = stream.next().await;
        assert!(
            matches!(ended, Some(Err(ShardError::NotLeader { .. }))),
            "{ended:?}"
        );
        assert!(stream.next().await.is_none());
        sd.close().await;
    })
    .await;
}
