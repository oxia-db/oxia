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

//! The tests of the calls that open a shard and move it from one role to the next, and of
//! those that it serves in each.

use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;

use futures_util::{StreamExt, stream};
use oxia_db::tests::{CapturedLogs, poll_now, put, puts};
use oxia_db::{INVALID_OFFSET, INVALID_TERM};
use oxia_stream::LocalClient;

use crate::director::tests::{INVALID_NAMESPACE, NAMESPACE, Sd, lead, simulate};
use crate::error::ShardError;
use crate::{Leadership, Role, ShardControl, ShardDirector, ShardReplication, ShardWriter};

/// A new term without a number is the one after the shard's, for a server without a coordinator: also
/// the first one, which opens it, those of calls that wait for each other, and none after the last.
#[compio::test]
async fn a_new_term_without_a_number_is_the_next_one() {
    simulate(async |env| {
        let sd = env.shard(1);
        let next = async || sd.new_term(None, None).await;
        assert_eq!(next().await.unwrap().term, 0);
        let (first, second) = tokio::join!(next(), next());
        assert_eq!((first.unwrap().term, second.unwrap().term), (1, 2));

        let last = sd.new_term(Some(i64::MAX), None).await;
        assert_eq!(last.unwrap().term, i64::MAX);
        let err = next().await.unwrap_err();
        assert!(
            matches!(err, ShardError::TermInvalid { current, .. } if current == i64::MAX),
            "{err}"
        );
        assert_eq!(
            (sd.settled_role().await, sd.term().await),
            (Role::Fenced, i64::MAX)
        );
        sd.close().await;
    })
    .await;
}

/// A leader steps down for a call of another leader of its term, and of no other term. The
/// log and the database stay open meanwhile.
#[compio::test]
async fn test_shards_director_get_or_create_follower() {
    simulate(async |env| {
        let sd = lead(&env, 1, 2, None).await;
        assert_eq!(
            (sd.settled_role().await, sd.term().await),
            (Role::Leader, 2)
        );
        sd.write_and_wait(puts(vec![put("a", "v")])).await.unwrap();

        // Should fail if the term is wrong
        let err = sd.truncate(1, 0).await.unwrap_err();
        assert!(matches!(err, ShardError::TermInvalid { .. }), "{err}");
        assert_eq!(sd.settled_role().await, Role::Leader);

        // Will step down if the term is correct
        assert_eq!(sd.truncate(2, 0).await.unwrap(), 0);
        assert_eq!(
            (sd.settled_role().await, sd.term().await),
            (Role::Follower, 2)
        );
        let err = sd
            .write_and_wait(puts(vec![put("b", "v")]))
            .await
            .unwrap_err();
        let role = Role::Follower;
        assert!(
            matches!(err, ShardError::NotLeader { role: r } if r == role),
            "{err}"
        );

        // And leads again
        lead_again(&sd, 2).await.unwrap();
        assert_eq!(sd.settled_role().await, Role::Leader);
        sd.write_and_wait(puts(vec![put("b", "v")])).await.unwrap();
        assert_eq!(sd.value_of(b"a").await.as_deref(), Some(&b"v"[..]));
        sd.close().await;
    })
    .await;
}

/// A leader steps down for a stream, or a snapshot, of another leader of its term, or of one
/// that doesn't say its term.
#[compio::test]
async fn test_shards_director_get_or_create_follower_for_a_stream() {
    simulate(async |env| {
        let sd = lead(&env, 1, 2, None).await;
        sd.write_and_wait(puts(vec![put("a", "v")])).await.unwrap();
        // Both of a leader that sends nothing
        let replicate = async |term| {
            let (client, requests, replies) = LocalClient::open(1);
            client.finish().await;
            let ended = sd.append_entries(term, None, requests, replies);
            ended.await
        };
        let install = async |term| {
            let (client, requests, replies) = LocalClient::open(1);
            client.finish().await;
            let ended = sd.install_snapshot(term, None, requests, replies);
            ended.await
        };

        for err in [replicate(1).await, install(1).await] {
            let err = err.unwrap_err();
            assert!(matches!(err, ShardError::TermInvalid { .. }), "{err}");
        }
        let err = lead_again(&sd, 2).await.unwrap_err();
        let role = Role::Leader;
        assert!(
            matches!(err, ShardError::RoleInvalid { role: r } if r == role),
            "{err}"
        );
        assert_eq!(sd.settled_role().await, Role::Leader);

        for term in [2, INVALID_TERM] {
            replicate(term).await.unwrap();
            assert_eq!(
                (sd.settled_role().await, sd.term().await),
                (Role::Fenced, 2)
            );
            lead_again(&sd, 2).await.unwrap();
            install(term).await.unwrap();
            assert_eq!(
                (sd.settled_role().await, sd.term().await),
                (Role::Fenced, 2)
            );
            lead_again(&sd, 2).await.unwrap();
        }
        assert_eq!(sd.value_of(b"a").await.as_deref(), Some(&b"v"[..]));
        sd.close().await;
    })
    .await;
}

/// The slot counts a shard while it leads, once, whatever ends it: a new term, another leader, a
/// deletion, or a close.
#[compio::test]
async fn it_counts_the_shards_that_lead() {
    simulate(async |env| {
        let director = Rc::clone(&env.director);
        let sd = env.shard(1);
        sd.new_term(Some(1), None).await.unwrap();
        assert_eq!(director.leaders(), 0);
        for term in 1..=3 {
            lead_again(&sd, term).await.unwrap();
            assert_eq!(director.leaders(), 1);
            lead_again(&sd, term).await.unwrap_err();
            assert_eq!(director.leaders(), 1);
            // As a call that goes on after the term
            let held = sd.leader().unwrap();
            sd.new_term(Some(term + 1), None).await.unwrap();
            assert_eq!(director.leaders(), 0);
            drop(held);
        }
        lead_again(&sd, 4).await.unwrap();
        let deleted = lead(&env, 2, 1, None).await;
        assert_eq!(director.leaders(), 2);

        sd.truncate(4, INVALID_OFFSET).await.unwrap();
        assert_eq!(director.leaders(), 1);
        lead_again(&sd, 4).await.unwrap();
        assert_eq!(director.leaders(), 2);

        deleted.delete(0).await.unwrap_err();
        assert_eq!(director.leaders(), 2);
        deleted.delete(1).await.unwrap();
        assert_eq!(director.leaders(), 1);
        director.remove(2);
        drop(deleted);
        assert_eq!(director.leaders(), 1);

        // One that steps down before it closes, and one that closes as it leads
        let stepped_down = lead(&env, 4, 1, None).await;
        stepped_down.new_term(Some(2), None).await.unwrap();
        for shard in [stepped_down, sd] {
            shard.close().await;
            shard.close().await;
        }
        assert_eq!(director.leaders(), 0);
    })
    .await;
}

/// A namespace that can't name a directory makes no shard: it would keep it, and never open its files.
/// The next call makes the shard, in its own.
#[compio::test]
async fn test_shards_director_open_with_an_invalid_namespace() {
    simulate(async |env| {
        let director = &env.director;
        let err = director.get_or_create(1, INVALID_NAMESPACE).unwrap_err();
        assert!(matches!(err, ShardError::NamespaceInvalid(_)), "{err}");
        assert!(err.to_string().contains("invalid path"), "{err}");
        let err = director.get(1, None).unwrap_err();
        assert!(matches!(err, ShardError::NotMember), "{err}");

        let sd = director.get_or_create(1, NAMESPACE).unwrap();
        sd.new_term(Some(1), None).await.unwrap();
        sd.close().await;
    })
    .await;
}

#[compio::test]
async fn test_shards_director_debug() {
    simulate(async |env| {
        let sd = env.shard(1);
        let director = format!("{:?}", env.director);
        assert!(director.contains("Shard { id: 1, .. }"), "{director}");
        sd.close().await;
    })
    .await;
}

/// Has `sd` lead `term` alone, once fenced in it.
async fn lead_again(sd: &Sd, term: i64) -> Result<(), ShardError> {
    let leadership = Leadership {
        term,
        replication_factor: 1,
        ..Leadership::default()
    };
    sd.become_leader(leadership).await
}

/// A stream of a client that is older than the files, which opened again after a failure, ends as well
/// once another member leads.
#[compio::test]
async fn it_ends_a_stream_that_is_older_than_the_files() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        let mut stream = pin!(sd.write_stream(stream::pending::<Result<_, ShardError>>()));
        assert!(poll_now(pin!(stream.next())).is_pending());

        env.fs.fail_at(1);
        sd.delete(1).await.unwrap_err();
        env.fs.stop_failing();
        sd.new_term(Some(2), None).await.unwrap();
        assert!(poll_now(pin!(stream.next())).is_pending());
        sd.truncate(2, INVALID_OFFSET).await.unwrap();
        let ended = poll_now(pin!(stream.next()));
        assert!(
            matches!(ended, Poll::Ready(Some(Err(ShardError::NotLeader { .. })))),
            "{ended:?}"
        );
        sd.close().await;
    })
    .await;
}

/// A shard stays in the namespace of the call that made it. A call that names another one is logged,
/// and gets the shard, even if that has its files open again after a failure.
#[compio::test]
async fn it_keeps_its_first_namespace() {
    let logs = CapturedLogs::new(tracing::Level::WARN);
    simulate(async |env| {
        let director = &env.director;
        let sd = director.get_or_create(1, NAMESPACE).unwrap();
        sd.new_term(Some(1), None).await.unwrap();
        env.fs.fail_at(1);
        sd.delete(1).await.unwrap_err();
        env.fs.stop_failing();
        for (called, term) in [("other", 2), (INVALID_NAMESPACE, 3)] {
            let same = director.get_or_create(1, called).unwrap();
            assert!(same.is_same(&sd));
            same.new_term(Some(term), None).await.unwrap();
        }
        assert!(!env.wal_dir.0.join("other").exists());
        sd.close().await;
    })
    .await;
    let logged = logs.lines("names another namespace");
    let named = format!("namespace=\"{NAMESPACE}\" shard=1 called=\"");
    assert_eq!(logged.len(), 2, "{logged:?}");
    assert!(
        logged.iter().all(|line| line.contains(&named)),
        "{logged:?}"
    );
}
