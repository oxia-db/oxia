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
use std::task::Poll;

use buffa::Message;
use oxia_db::tests::poll_now;
use oxia_error::{Code, ProtocolError};
use oxia_proto::replication::{GetStatusRequest, GetStatusResponse, ServingStatus};
use oxia_shard::{Shard, ShardControl, ShardDirector};

use super::fixtures::{GET_STATUS, NAMESPACE, NEW_TERM, new_term, simulate};

#[compio::test]
async fn test_internal_get_status_follower_error() {
    simulate(async |env| {
        let shard = env.shard(1);
        shard.close().await.unwrap();
        let request = GetStatusRequest {
            shard: 1,
            ..GetStatusRequest::default()
        };
        let (_, status) = env.call(GET_STATUS, &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::ResourceUnavailable)
        );
    })
    .await;
}

/// A status asked while the shard changes doesn't wait for the change, as that of Go's follower: it
/// is the one from before it.
#[compio::test]
async fn test_internal_get_status_while_the_shard_becomes_a_follower() {
    simulate(async |env| {
        let shard = env.shard(1);
        env.call(NEW_TERM, &new_term(1, 1)).await;

        let request = GetStatusRequest {
            shard: 1,
            ..GetStatusRequest::default()
        };
        let mut fencing = pin!(shard.new_term(NAMESPACE, Some(2), None));
        assert!(poll_now(fencing.as_mut()).is_pending());
        let Poll::Ready((response, status)) = poll_now(env.call(GET_STATUS, &request)) else {
            panic!("it waits for the change");
        };
        assert_eq!(status.code(), Code::Ok, "{status}");
        let response = GetStatusResponse::decode_from_slice(&response.unwrap()).unwrap();
        assert_eq!(response.term, 1);

        fencing.await.unwrap();
        let (response, _) = env.call(GET_STATUS, &request).await;
        let response = GetStatusResponse::decode_from_slice(&response.unwrap()).unwrap();
        assert_eq!(response.term, 2);
        shard.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_internal_get_status_director_error() {
    simulate(async |env| {
        // Neither a follower nor a leader
        let shard = env.shard(1);
        let request = GetStatusRequest {
            shard: 1,
            ..GetStatusRequest::default()
        };
        let (_, status) = env.call(GET_STATUS, &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotMember)
        );
        shard.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_internal_get_status_of_the_leader() {
    simulate(async |env| {
        let shard = env.leader(1, 1).await;
        let request = GetStatusRequest {
            shard: 1,
            ..GetStatusRequest::default()
        };
        let (response, status) = env.call(GET_STATUS, &request).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        let response = GetStatusResponse::decode_from_slice(&response.unwrap()).unwrap();
        assert_eq!(response.term, 1);
        assert_eq!(response.status.as_known(), Some(ServingStatus::LEADER));
        shard.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_internal_get_status_of_a_closed_follower() {
    simulate(async |env| {
        let shard = env.shard(1);
        shard.open(NAMESPACE, None).await.unwrap();
        shard.close().await.unwrap();
        let request = GetStatusRequest {
            shard: 1,
            ..GetStatusRequest::default()
        };
        let (response, status) = env.call(GET_STATUS, &request).await;
        assert!(response.is_none());
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::ResourceUnavailable)
        );
        shard.close().await.unwrap();
    })
    .await;
}

/// A slot without the shard says that it is no member of it, and one that
/// closes refuses the call, as those of the shards that it runs.
#[compio::test]
async fn test_internal_get_status_of_a_shard_that_is_not_here() {
    simulate(async |env| {
        let request = GetStatusRequest {
            shard: 2,
            ..GetStatusRequest::default()
        };
        let request = request.encode_to_vec();
        let status = env.answer(GET_STATUS, &request).await.unwrap_err();
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotMember)
        );
        env.director.close().await;
        let status = env.answer(GET_STATUS, &request).await.unwrap_err();
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::ResourceUnavailable)
        );
    })
    .await;
}
