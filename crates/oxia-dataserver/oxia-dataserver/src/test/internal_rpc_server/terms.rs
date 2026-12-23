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

use std::future::poll_fn;
use std::pin::Pin;
use std::rc::Rc;
use std::task::Poll;

use buffa::Message;
use bytes::Bytes;
use http::HeaderMap;
use oxia_error::Code;
use oxia_error::ProtocolError;
use oxia_proto::replication::{BecomeLeaderRequest, EntryId, LogEntry};

use super::fixtures::NoProvider;
use super::fixtures::{
    BECOME_LEADER, NAMESPACE, NEW_TERM, become_leader, new_term, simulate, simulate_with,
};
use crate::internal_rpc_server::serve;
use crate::router::method::{Port, find};
use crate::router::shards::Shard;
use crate::router::stream::Open;
use crate::rpc::rpc_provider::tests::FakeReplicationRpc;
use oxia_wal as wal;

#[test]
fn test_internal_new_term_follower_error() {
    simulate(async |env| {
        let director = env.shard(1);
        director
            .get_or_create_follower(NAMESPACE, 2, None)
            .await
            .unwrap();
        let (response, status) = env.call(&director, NEW_TERM, &new_term(1, 2)).await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        assert!(response.is_some());

        let (_, status) = env.call(&director, NEW_TERM, &new_term(1, 1)).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidTerm)
        );
        director.follower().unwrap().close().await.unwrap();
    });
}

#[test]
fn test_internal_new_term_leader_error() {
    simulate(async |env| {
        let director = env.leader(1, 2).await;
        let (_, status) = env.call(&director, NEW_TERM, &new_term(1, 1)).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidTerm)
        );
        director.leader().unwrap().close().await.unwrap();
    });
}

#[test]
fn test_internal_become_leader_error() {
    simulate(async |env| {
        let director = env.shard(1);
        let (_, status) = env.call(&director, NEW_TERM, &new_term(1, 1)).await;
        assert_eq!(status.code(), Code::Ok, "{status}");

        let (_, status) = env
            .call(&director, BECOME_LEADER, &become_leader(1, 2))
            .await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidTerm)
        );

        let (response, status) = env
            .call(&director, BECOME_LEADER, &become_leader(1, 1))
            .await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        assert!(response.is_some());
        director.leader().unwrap().close().await.unwrap();
    });
}

#[test]
fn test_internal_new_term_get_or_create_leader_error() {
    simulate(async |env| {
        let director = env.shard(1);
        Shard::close(Rc::clone(&director)).await;
        let (_, status) = env.call(&director, NEW_TERM, &new_term(1, 1)).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::ResourceUnavailable)
        );
    });
}

/// A coordinator that cancels BecomeLeader while the leader waits for its
/// followers to commit the entries of its log ends the call, as Go's leader
/// waits with the context of the call: it closes the cursors of the
/// followers it started.
#[test]
fn test_internal_become_leader_cancelled_while_the_followers_commit() {
    let fake = Rc::new(FakeReplicationRpc::default());
    fake.manual_acks.set(true);
    let rpc = {
        let fake = Rc::clone(&fake);
        move |_| fake
    };
    simulate_with(rpc, async |env| {
        let wal = wal::Factory::new(
            env.fs.clone(),
            env.runtime.clone(),
            wal::FactoryOptions {
                base_dir: "wal".into(),
                ..wal::FactoryOptions::default()
            },
        );
        let log = wal.new_wal(NAMESPACE, 1, NoProvider).await.unwrap();
        let entry = LogEntry {
            term: 1,
            offset: 0,
            ..LogEntry::default()
        };
        log.append(&entry).await.unwrap();
        log.close().await.unwrap();
        let director = env.shard(1);
        let (_, status) = env.call(&director, NEW_TERM, &new_term(1, 2)).await;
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
        let head = Open {
            method: find(Port::Internal, BECOME_LEADER).unwrap(),
            shard: 1,
            term: None,
            metadata: HeaderMap::new(),
            deadline: None,
        };
        let request = Bytes::from(request.encode_to_vec());
        let (caller, end) = env.streams.open_here(head, Some(request));
        let mut served = env.runtime.spawn({
            let director = Rc::clone(&director);
            async move { serve(&director, end).await }
        });
        fake.append("f1", 0).await;
        assert!(poll_fn(|cx| Poll::Ready(Pin::new(&mut served).poll(cx).is_pending())).await);
        assert_eq!(fake.open.get(), 1);

        drop(caller);
        served.await;

        assert_eq!(
            director.leader().unwrap().role(),
            oxia_dsdp::controller::term::Role::Fenced
        );
        assert_eq!(fake.open.get(), 0);
        director.leader().unwrap().close().await.unwrap();
    });
}

#[test]
fn test_internal_become_leader_get_or_create_leader_error() {
    simulate(async |env| {
        let director = env.shard(1);
        Shard::close(Rc::clone(&director)).await;
        let (_, status) = env
            .call(&director, BECOME_LEADER, &become_leader(1, 1))
            .await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::ResourceUnavailable)
        );
    });
}

/// A new term while the shard becomes a follower is the follower's, as Go's
/// `NewTerm` waits for the lock of the director to get it: the follower stays.
#[test]
fn test_internal_new_term_while_the_shard_becomes_a_follower() {
    simulate(async |env| {
        let director = env.shard(1);
        env.call(&director, NEW_TERM, &new_term(1, 1)).await;

        let (_, status) = env
            .call_while_becoming_a_follower(&director, NEW_TERM, &new_term(1, 2))
            .await;
        assert_eq!(status.code(), Code::Ok, "{status}");
        let follower = director.follower().unwrap();
        assert_eq!(follower.term(), 2);
        Shard::close(director).await;
    });
}

/// A shard whose leader can't open, as its disk fails, refuses NewTerm.
#[test]
fn test_internal_new_term_leader_open_error() {
    simulate(async |env| {
        let director = env.shard(1);
        env.fs.fail_at(1);
        let (response, status) = env.call(&director, NEW_TERM, &new_term(1, 1)).await;
        env.fs.stop_failing();
        assert!(response.is_none());
        assert_ne!(status.code(), Code::Ok, "{status}");
        assert!(director.leader().is_err());
        Shard::close(director).await;
    });
}
