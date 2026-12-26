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

use buffa::Message;
use oxia_error::Code;
use oxia_error::ProtocolError;
use oxia_proto::replication::{GetStatusRequest, GetStatusResponse, ServingStatus};

use super::fixtures::{GET_STATUS, NAMESPACE, NEW_TERM, new_term, simulate};

#[test]
fn test_internal_get_status_follower_error() {
    simulate(async |env| {
        let director = env.shard(1);
        director.close_controller().await;
        let request = GetStatusRequest {
            shard: 1,
            ..GetStatusRequest::default()
        };
        let (_, status) = env.call(&director, GET_STATUS, &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::ResourceUnavailable)
        );
    });
}

/// A status asked while the shard becomes a follower waits for the follower,
/// as Go's `GetFollower` waits for the lock of the director: the shard is
/// never without a controller in between.
#[test]
fn test_internal_get_status_while_the_shard_becomes_a_follower() {
    simulate(async |env| {
        let director = env.shard(1);
        env.call(&director, NEW_TERM, &new_term(1, 1)).await;

        let request = GetStatusRequest {
            shard: 1,
            ..GetStatusRequest::default()
        };
        let (_, status) = env
            .call_while_becoming_a_follower(&director, GET_STATUS, &request)
            .await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        director.close_controller().await;
    });
}

#[test]
fn test_internal_get_status_director_error() {
    simulate(async |env| {
        // Neither a follower nor a leader
        let director = env.shard(1);
        let request = GetStatusRequest {
            shard: 1,
            ..GetStatusRequest::default()
        };
        let (_, status) = env.call(&director, GET_STATUS, &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotMember)
        );
        director.close_controller().await;
    });
}

#[test]
fn test_internal_get_status_of_the_leader() {
    simulate(async |env| {
        let director = env.leader(1, 1).await;
        let request = GetStatusRequest {
            shard: 1,
            ..GetStatusRequest::default()
        };
        let (response, status) = env.call(&director, GET_STATUS, &request).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        let response = GetStatusResponse::decode_from_slice(&response.unwrap()).unwrap();
        assert_eq!(response.term, 1);
        assert_eq!(response.status.as_known(), Some(ServingStatus::LEADER));
        director.close_controller().await;
    });
}

#[test]
fn test_internal_get_status_of_a_closed_follower() {
    simulate(async |env| {
        let director = env.shard(1);
        director
            .get_or_create_follower(NAMESPACE, 1, None)
            .await
            .unwrap();
        director.follower().unwrap().close().await.unwrap();
        let request = GetStatusRequest {
            shard: 1,
            ..GetStatusRequest::default()
        };
        let (response, status) = env.call(&director, GET_STATUS, &request).await;
        assert!(response.is_none());
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::ResourceConflict)
        );
        director.close_controller().await;
    });
}

/// A core without the shard says that it is no member of it, and one that
/// closes refuses the call, as those of the shards that it runs.
#[test]
fn test_internal_get_status_of_a_shard_that_is_not_here() {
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
    });
}
