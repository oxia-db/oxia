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

use std::rc::Rc;
use std::time::Duration;

use buffa::Message;
use http::HeaderMap;
use oxia_ds_db::tests::poll_now;
use oxia_ds_shard::error::ShardError;
use oxia_ds_shard::tests::{append_all, called, open};
use oxia_ds_shard::transport::tests::FakeReplicationProvider;
use oxia_ds_shard::{INVALID_OFFSET, ShardControl};
use oxia_error::{Code, ProtocolError};
use oxia_proto::replication::{BecomeLeaderRequest, EntryId, LogEntry};
use oxia_rt::yield_now;

use super::fixtures::{
    BECOME_LEADER, NEW_TERM, become_leader, capture_logs, new_term, simulate, simulate_with,
};

#[compio::test]
async fn test_internal_new_term_follower_error() {
    simulate(async |env| {
        let shard = env.shard(1);
        shard.open(None).await.unwrap();
        let (response, status) = env.call(NEW_TERM, &new_term(1, 2)).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        assert!(response.is_some());

        let (_, status) = env.call(NEW_TERM, &new_term(1, 1)).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidTerm)
        );
        shard.close().await;
    })
    .await;
}

#[compio::test]
async fn test_internal_new_term_leader_error() {
    simulate(async |env| {
        let shard = env.leader(1, 2).await;
        let (_, status) = env.call(NEW_TERM, &new_term(1, 1)).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidTerm)
        );
        shard.close().await;
    })
    .await;
}

#[compio::test]
async fn test_internal_become_leader_error() {
    simulate(async |env| {
        let shard = env.shard(1);
        let (_, status) = env.call(NEW_TERM, &new_term(1, 1)).await;
        assert_eq!(status.code(), Code::Ok, "{status}");

        let (_, status) = env.call(BECOME_LEADER, &become_leader(1, 2)).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidTerm)
        );

        let (response, status) = env.call(BECOME_LEADER, &become_leader(1, 1)).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        assert!(response.is_some());
        shard.close().await;
    })
    .await;
}

#[compio::test]
async fn test_internal_new_term_get_or_create_leader_error() {
    simulate(async |env| {
        let shard = env.shard(1);
        shard.close().await;
        let (_, status) = env.call(NEW_TERM, &new_term(1, 1)).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::ResourceUnavailable)
        );
    })
    .await;
}

/// A coordinator that cancels BecomeLeader while the leader waits for its
/// followers to commit the entries of its log ends the call, as Go's leader
/// waits with the context of the call: it closes the cursors of the
/// followers it started.
#[compio::test]
async fn test_internal_become_leader_cancelled_while_the_followers_commit() {
    let replication_provider = || {
        let fake = FakeReplicationProvider::default();
        fake.manual_acks.set(true);
        Rc::new(fake)
    };
    simulate_with(replication_provider, async |env| {
        let fake = env.director.replication_provider();
        let log = open(&env.wal_dir.0, 1, INVALID_OFFSET).await.unwrap();
        let entry = LogEntry {
            term: 1,
            offset: 0,
            ..LogEntry::default()
        };
        append_all(&log, [entry]).await;
        log.close().await.unwrap();
        let shard = env.shard(1);
        let (_, status) = env.call(NEW_TERM, &new_term(1, 2)).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        let empty_head = EntryId {
            term: -1,
            offset: -1,
            ..EntryId::default()
        };
        let request = BecomeLeaderRequest {
            replication_factor: 2,
            follower_maps: [("f1".to_owned(), empty_head)].into_iter().collect(),
            ..become_leader(1, 2)
        };
        let server = env.serve().await;
        let client = server.client();
        let electing = client.invoke(
            BECOME_LEADER,
            request.encode_to_bytes(),
            HeaderMap::new(),
            None,
        );
        let is_waiting = async {
            fake.append("f1", 0).await;
            oxia_rt::sleep(Duration::from_millis(10)).await;
        };
        tokio::select! {
            ended = electing => panic!("the election ended: {ended:?}"),
            () = is_waiting => {}
        }
        assert_eq!(fake.open.get(), 1);

        // The coordinator is gone
        let fenced = async {
            while fake.open.get() > 0 {
                oxia_rt::sleep(Duration::from_millis(1)).await;
            }
            shard.settled_role().await
        };
        let logs = capture_logs(async {
            let role = oxia_rt::timeout(Duration::from_secs(10), fenced).await;
            assert_eq!(role.expect("it goes on"), oxia_ds_shard::Role::Fenced);
            oxia_rt::yield_now().await;
        });
        let logs = logs.await;
        assert_eq!(logs.len(), 1, "{logs:?}");
        assert!(logs[0].contains("BecomeLeader failed"), "{logs:?}");
        shard.close().await;
    })
    .await;
}

#[compio::test]
async fn test_internal_become_leader_get_or_create_leader_error() {
    simulate(async |env| {
        let shard = env.shard(1);
        shard.close().await;
        let (_, status) = env.call(BECOME_LEADER, &become_leader(1, 1)).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::ResourceUnavailable)
        );
    })
    .await;
}

/// A new term that comes while the shard takes an earlier one waits for it, as it waits for no other
/// server.
#[compio::test]
async fn test_internal_new_term_while_the_shard_becomes_a_follower() {
    simulate(async |env| {
        let shard = env.shard(1);
        env.call(NEW_TERM, &new_term(1, 1)).await;

        let mut earlier = called(&shard, async |shard| shard.new_term(Some(2), None).await);
        assert!(poll_now(&mut earlier).is_pending());
        // It is under way: a later one that waits with it would go ahead of it
        yield_now().await;
        let (_, status) = env.call(NEW_TERM, &new_term(1, 3)).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        earlier.await.unwrap();
        assert_eq!(shard.term().await, 3);
        shard.close().await;
    })
    .await;
}

/// A shard whose leader can't open, as its disk fails, refuses NewTerm.
#[compio::test]
async fn test_internal_new_term_leader_open_error() {
    simulate(async |env| {
        let shard = env.shard(1);
        env.fs.fail_at(1);
        let (response, status) = env.call(NEW_TERM, &new_term(1, 1)).await;
        env.fs.stop_failing();
        assert!(response.is_none());
        assert_ne!(status.code(), Code::Ok, "{status}");
        let error = shard.get_status().await.unwrap_err();
        assert!(matches!(error, ShardError::NotMember), "{error}");
        shard.close().await;
    })
    .await;
}
