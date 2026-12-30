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

use std::time::Duration;

use buffa::Message;
use http::HeaderMap;
use oxia_ds_shard::{Role, ShardDirector, ShardRole};
use oxia_error::ProtocolError;
use oxia_proto::replication::{
    AddFollowerRequest, DeleteShardRequest, FreezeShardRequest, GetStatusRequest,
    RemoveObserverRequest,
};

use super::fixtures::{
    ADD_FOLLOWER, BECOME_LEADER, DELETE_SHARD, FREEZE_SHARD, GET_STATUS, NAMESPACE, NEW_TERM,
    REMOVE_OBSERVER, become_leader, capture_logs, new_term, simulate,
};

/// A call goes on to its end as the coordinator gives up on it: a shard that is deleted meanwhile goes with its files,
/// and its slot forgets it.
#[compio::test]
async fn test_internal_call_goes_on_without_its_coordinator() {
    simulate(async |env| {
        let shard = env.leader(1, 1).await;
        // The database goes once nobody reads it
        let reading = shard.reading().await.unwrap();
        let server = env.serve().await;
        let client = server.client();
        let delete = DeleteShardRequest {
            namespace: NAMESPACE.into(),
            shard: 1,
            term: 1,
            ..DeleteShardRequest::default()
        };
        let deleting = client.invoke(
            DELETE_SHARD,
            delete.encode_to_bytes(),
            HeaderMap::new(),
            None,
        );
        tokio::select! {
            deleted = deleting => panic!("it doesn't wait for the reader: {deleted:?}"),
            () = wait_until(|| shard.role() == Role::NotMember) => {}
        }
        // The call has ended for the server by the time that it answers the next one of the connection
        let status = GetStatusRequest {
            shard: 1,
            ..GetStatusRequest::default()
        };
        let status = client.invoke(GET_STATUS, status.encode_to_bytes(), HeaderMap::new(), None);
        status.await.unwrap_err();
        assert!(env.director.get(1).is_ok());

        drop(reading);
        wait_until(|| env.director.get(1).is_err()).await;
    })
    .await;
}

/// Waits until `done`, for 10 s at most.
async fn wait_until(done: impl Fn() -> bool) {
    let waiting = async {
        while !done() {
            oxia_rt::sleep(Duration::from_millis(1)).await;
        }
    };
    let waited = oxia_rt::timeout(Duration::from_secs(10), waiting).await;
    waited.expect("it doesn't come");
}

/// A call that doesn't make a shard is told that no member of it is here, or no leader. Once the server
/// closes, no call makes one, and each is to be tried again.
#[compio::test]
async fn test_internal_calls_for_a_shard_that_is_not_here() {
    simulate(async |env| {
        let add_follower = AddFollowerRequest {
            shard: 1,
            term: 1,
            ..AddFollowerRequest::default()
        };
        let remove_observer = RemoveObserverRequest {
            shard: 1,
            term: 1,
            ..RemoveObserverRequest::default()
        };
        let freeze = FreezeShardRequest {
            shard: 1,
            term: 1,
            ..FreezeShardRequest::default()
        };
        let delete = DeleteShardRequest {
            shard: 1,
            term: 1,
            ..DeleteShardRequest::default()
        };
        let get_status = GetStatusRequest {
            shard: 1,
            ..GetStatusRequest::default()
        };
        let calls = [
            (NEW_TERM, new_term(1, 1).encode_to_vec()),
            (BECOME_LEADER, become_leader(1, 1).encode_to_vec()),
            (DELETE_SHARD, delete.encode_to_vec()),
            (ADD_FOLLOWER, add_follower.encode_to_vec()),
            (REMOVE_OBSERVER, remove_observer.encode_to_vec()),
            (FREEZE_SHARD, freeze.encode_to_vec()),
            (GET_STATUS, get_status.encode_to_vec()),
        ];
        let missing = [
            ProtocolError::NodeIsNotLeader,
            ProtocolError::NodeIsNotLeader,
            ProtocolError::NodeIsNotLeader,
            ProtocolError::NodeIsNotMember,
        ];
        for ((path, message), expected) in calls[3..].iter().zip(missing) {
            let status = env.answer(path, message).await.expect_err(path);
            assert_eq!(
                ProtocolError::from_status(&status),
                Some(expected),
                "{path}"
            );
        }
        assert!(env.director.get(1).is_err());
        env.director.close().await;
        for (path, message) in calls {
            let status = env.answer(path, &message).await.expect_err(path);
            let expected = Some(ProtocolError::ResourceUnavailable);
            assert_eq!(ProtocolError::from_status(&status), expected, "{path}");
        }
        assert!(env.director.get(1).is_err());
    })
    .await;
}

/// The calls of the coordinator are logged, with their shard and term.
#[compio::test]
async fn test_internal_calls_log_their_requests() {
    simulate(async |env| {
        let logs = capture_logs(async {
            let shard = env.shard(1);
            env.call(NEW_TERM, &new_term(1, 1)).await;
            env.call(BECOME_LEADER, &become_leader(1, 1)).await;
            let request = RemoveObserverRequest {
                shard: 1,
                term: 1,
                ..RemoveObserverRequest::default()
            };
            env.call(REMOVE_OBSERVER, &request).await;
            let request = FreezeShardRequest {
                shard: 1,
                term: 1,
                ..FreezeShardRequest::default()
            };
            env.call(FREEZE_SHARD, &request).await;
            shard.close().await;
        })
        .await;
        for message in [
            "Received NewTerm request",
            "Received BecomeLeader request",
            "Received RemoveObserver request",
            "Received FreezeShard request",
        ] {
            assert!(
                logs.iter().any(|line| line.contains(message)),
                "{message}: {logs:?}"
            );
        }
    })
    .await;
}
