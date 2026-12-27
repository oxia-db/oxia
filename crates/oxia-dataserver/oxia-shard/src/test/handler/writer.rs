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

use std::pin::pin;
use std::time::Duration;

use futures_util::StreamExt;
use oxia_db::tests::{poll_now, put, puts};

use super::*;
use crate::director::tests::{NAMESPACE, lead, simulate};
use crate::{Leadership, Role, ShardControl, ShardDirector, ShardReplication};

/// `n` writes of a record each.
fn writes(n: usize) -> impl Stream<Item = Result<WriteRequest, ShardError>> {
    stream::iter((0..n).map(|i| Ok(puts(vec![put(format!("k{i}"), "v")]))))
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
        sd.close().await.unwrap();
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

        sd.new_term(NAMESPACE, Some(2), None).await.unwrap();
        let mut stream = pin!(sd.write_stream(writes(1)));
        let ended = stream.next().await;
        assert!(
            matches!(ended, Some(Err(ShardError::NotLeader { .. }))),
            "{ended:?}"
        );
        assert!(stream.next().await.is_none());
        sd.close().await.unwrap();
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
        sd.close().await.unwrap();
    })
    .await;
}

/// The shard takes the writes before the first has its response, up to the limit. The stream ends as
/// the shard follows another leader, though a majority doesn't hold its writes.
#[compio::test]
async fn it_takes_the_writes_up_to_the_limit() {
    simulate(async |env| {
        // There is no follower: no write is committed
        let sd = env.director.get_or_create(1).unwrap();
        sd.new_term(NAMESPACE, Some(1), None).await.unwrap();
        let leadership = Leadership {
            term: 1,
            replication_factor: 2,
            ..Leadership::default()
        };
        sd.become_leader(NAMESPACE, leadership).await.unwrap();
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

        sd.new_term(NAMESPACE, Some(2), None).await.unwrap();
        sd.truncate(NAMESPACE, 2, last).await.unwrap();
        let ended = stream.next().await;
        let role = Role::Leader;
        assert!(
            matches!(&ended, Some(Err(ShardError::NotLeader { role: r })) if *r == role),
            "{ended:?}"
        );
        assert!(stream.next().await.is_none());
        sd.close().await.unwrap();
    })
    .await;
}
