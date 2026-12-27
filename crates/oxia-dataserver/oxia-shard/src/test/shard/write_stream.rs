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

use std::future::pending;
use std::pin::pin;
use std::task::Poll;

use oxia_db::tests::{poll_now, put, puts};

use super::*;
use crate::director::tests::{NAMESPACE, lead, simulate};
use crate::{Role, Shard, ShardControl, ShardReplication};

/// The next of `n` writes of a record each, or none after the last.
fn writes(n: usize) -> impl AsyncFnMut() -> Result<Option<WriteRequest>, ShardError> {
    let mut left = 0..n;
    async move || {
        let i = left.next();
        Ok(i.map(|i| puts(vec![put(format!("k{i}"), "v")])))
    }
}

/// The responses come in the order of the writes, and the stream ends after the last.
#[compio::test]
async fn it_answers_the_writes_in_their_order() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        let mut versions = Vec::new();
        let answer = async |response: WriteResponse| {
            versions.push(response.puts[0].version.version_id);
            Ok(())
        };
        sd.write_stream(writes(5), answer).await.unwrap();
        assert_eq!(versions, [0, 1, 2, 3, 4]);
        sd.write_stream(writes(0), async |_| Ok(())).await.unwrap();
        sd.close().await.unwrap();
    })
    .await;
}

/// It ends with the first error, of the requests or of who takes the responses.
#[compio::test]
async fn it_ends_with_the_errors_of_its_client() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        let refused = async || Err(ShardError::SessionNotFound);
        let ended = sd.write_stream(refused, async |_| Ok(())).await;
        assert!(
            matches!(ended, Err(ShardError::SessionNotFound)),
            "{ended:?}"
        );
        let gone = async |_| Err(ShardError::Cancelled);
        let ended = sd.write_stream(writes(1), gone).await;
        assert!(matches!(ended, Err(ShardError::Cancelled)), "{ended:?}");
        sd.close().await.unwrap();
    })
    .await;
}

/// While a client takes no response, the shard takes its writes, up to the limit. The stream ends as
/// the shard follows another leader, though it still waits for that client.
#[compio::test]
async fn it_ends_while_its_client_takes_no_response() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        let total = MAX_WRITE_STREAM_PENDING_WRITES + 100;
        let mut stream = pin!(sd.write_stream(writes(total), async |_| pending().await));
        // One more is with who takes the responses
        let last = i64::try_from(MAX_WRITE_STREAM_PENDING_WRITES).unwrap();
        while sd.applied_offset().await < last {
            assert!(poll_now(stream.as_mut()).is_pending());
            oxia_rt::yield_now().await;
        }
        for _ in 0..100 {
            assert!(poll_now(stream.as_mut()).is_pending());
            oxia_rt::yield_now().await;
        }
        assert_eq!(sd.applied_offset().await, last);

        sd.new_term(NAMESPACE, Some(2), None).await.unwrap();
        assert!(poll_now(stream.as_mut()).is_pending());
        sd.truncate(NAMESPACE, 2, last).await.unwrap();
        let ended = poll_now(stream.as_mut());
        let role = Role::Leader;
        assert!(
            matches!(&ended, Poll::Ready(Err(ShardError::NotLeader { role: r })) if *r == role),
            "{ended:?}"
        );
        sd.close().await.unwrap();
    })
    .await;
}
