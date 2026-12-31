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

//! How a data slot leads its part of the initial shards.

use std::pin::pin;

use oxia_ds_db::tests::poll_now;
use oxia_ds_shard::Role;
use oxia_ds_shard::tests::simulate;
use oxia_error::ProtocolError;

use super::*;
use crate::tests::fixtures::SHARDS;

/// Each shard leads in a new term, until one fails: here at the last term.
#[compio::test]
async fn test_data_slot_leads_its_initial_shards() {
    simulate(async |env| {
        let director = &*env.director;
        let ctx = CancellationToken::new();
        let lead = |shards| lead_shards(&ctx, director, shards, SHARDS);
        let shard = |id| director.get(id).unwrap();
        let term_of = async |id| shard(id).get_status().await.unwrap().term;
        lead(vec![1, 2]).await.unwrap();
        let term = term_of(1).await;
        assert_eq!(term_of(2).await, term);
        lead(vec![1]).await.unwrap();
        assert_eq!(term_of(1).await, term + 1);

        let second = shard(2);
        second.new_term(Some(i64::MAX), None).await.unwrap();
        let error = lead(vec![1, 2, 3]).await.unwrap_err();
        let SlotError::LeadershipFailed { shard, source } = &error else {
            panic!("{error}")
        };
        assert_eq!(*shard, 2);
        let protocol = ProtocolError::from_status(source);
        assert_eq!(protocol, Some(ProtocolError::InvalidTerm));
        let message = error.to_string();
        assert!(message.starts_with("failed to lead shard 2: "), "{message}");
        assert_eq!(term_of(1).await, term + 2);
        director.get(3).unwrap_err();
    })
    .await;
}

/// A server that closes as it starts doesn't cut the shard that it comes to, whose files then close as those of any
/// other. No other one starts.
#[compio::test]
async fn test_data_slot_cuts_no_initial_shard_as_it_stops() {
    simulate(async |env| {
        let (director, ctx) = (&*env.director, CancellationToken::new());
        let mut leading = pin!(lead_shards(&ctx, director, vec![1, 2], SHARDS));
        assert!(poll_now(leading.as_mut()).is_pending());
        ctx.cancel();
        let error = leading.await.unwrap_err();
        assert!(
            matches!(error, SlotError::LeadershipFailed { shard: 1, .. }),
            "{error}"
        );
        let status = director.get(1).unwrap().get_status().await.unwrap();
        assert_eq!((status.role, status.term), (Role::Fenced, 0));

        let refused = lead_shards(&ctx, director, vec![2], SHARDS).await;
        assert!(matches!(refused, Err(SlotError::ServerClosing)));
        director.get(2).unwrap_err();
    })
    .await;
}
