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

use oxia_error::ProtocolError;
use oxia_shard::tests::{NAMESPACE, simulate};

use super::*;
use crate::slot::tests::fixtures::SHARDS;

/// Each shard leads in a new term, until one fails: here at the last term.
#[compio::test]
async fn test_data_slot_leads_its_initial_shards() {
    simulate(async |env| {
        let director = &*env.director;
        let lead = |shards| lead_shards(director, shards, SHARDS);
        let shard = |id| director.get(id, None).unwrap();
        let term_of = async |id| shard(id).get_status().await.unwrap().term;
        lead(vec![1, 2]).await.unwrap();
        let term = term_of(1).await;
        assert_eq!(term_of(2).await, term);
        lead(vec![1]).await.unwrap();
        assert_eq!(term_of(1).await, term + 1);

        let second = shard(2);
        second
            .new_term(NAMESPACE, Some(i64::MAX), None)
            .await
            .unwrap();
        let error = lead(vec![1, 2, 3]).await.unwrap_err();
        let DataServerError::LeadershipFailed { shard, source } = &error else {
            panic!("{error}")
        };
        assert_eq!(*shard, 2);
        let protocol = ProtocolError::from_status(source);
        assert_eq!(protocol, Some(ProtocolError::InvalidTerm));
        let message = error.to_string();
        assert!(message.starts_with("failed to lead shard 2: "), "{message}");
        assert_eq!(term_of(1).await, term + 2);
        director.get(3, None).unwrap_err();
    })
    .await;
}
