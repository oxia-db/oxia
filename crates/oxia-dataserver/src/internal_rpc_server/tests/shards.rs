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
use oxia_common::constant::ProtocolError;
use oxia_common::rpc::grpc::Code;
use oxia_proto::replication::{DeleteShardRequest, FreezeShardRequest, FreezeShardResponse};

use super::fixtures::{DELETE_SHARD, FREEZE_SHARD, NAMESPACE, simulate};
use crate::router::shards::Shard;

#[test]
fn test_internal_freeze_shard_error() {
    simulate(async |env| {
        let director = env.leader(1, 1).await;
        let request = FreezeShardRequest {
            shard: 1,
            term: 2,
            frozen: true,
            ..FreezeShardRequest::default()
        };
        let (_, status) = env.call(&director, FREEZE_SHARD, &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidTerm)
        );

        let request = FreezeShardRequest {
            shard: 1,
            term: 1,
            frozen: true,
            ..FreezeShardRequest::default()
        };
        let (response, status) = env.call(&director, FREEZE_SHARD, &request).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        let response = FreezeShardResponse::decode_from_slice(&response.unwrap()).unwrap();
        assert_eq!(response.head_offset, -1);
        director.leader().unwrap().close().await.unwrap();
    });
}

#[test]
fn test_internal_freeze_shard_not_leader() {
    simulate(async |env| {
        let director = env.shard(1);
        director
            .get_or_create_follower(NAMESPACE, 1, None)
            .await
            .unwrap();
        let request = FreezeShardRequest {
            shard: 1,
            term: 1,
            frozen: true,
            ..FreezeShardRequest::default()
        };
        let (_, status) = env.call(&director, FREEZE_SHARD, &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotLeader)
        );
        director.follower().unwrap().close().await.unwrap();
    });
}

#[test]
fn test_internal_delete_shard() {
    simulate(async |env| {
        let director = env.leader(1, 1).await;
        let request = DeleteShardRequest {
            namespace: NAMESPACE.into(),
            shard: 1,
            term: 1,
            ..DeleteShardRequest::default()
        };
        let (response, status) = env.call(&director, DELETE_SHARD, &request).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        assert!(response.is_some());
        Shard::close(director).await;
    });
}

#[test]
fn test_internal_delete_shard_invalid_term() {
    simulate(async |env| {
        let director = env.leader(1, 1).await;
        let request = DeleteShardRequest {
            namespace: NAMESPACE.into(),
            shard: 1,
            term: 0,
            ..DeleteShardRequest::default()
        };
        let (response, status) = env.call(&director, DELETE_SHARD, &request).await;
        assert!(response.is_none());
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidTerm)
        );
        Shard::close(director).await;
    });
}
