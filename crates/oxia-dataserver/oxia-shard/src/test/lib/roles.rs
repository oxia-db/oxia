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

use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::Poll;
use std::time::Duration;

use futures_util::{StreamExt, TryStreamExt, stream};
use oxia_db::tests::{CapturedLogs, poll_now, put, puts};
use oxia_db::{INVALID_OFFSET, INVALID_TERM};
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{ListRequestView, PutRequest};
use oxia_stream::LocalClient;

use crate::director::tests::{INVALID_NAMESPACE, NAMESPACE, Sd, lead, simulate};
use crate::error::ShardError;
use crate::{
    Leadership, NewTermConfig, Role, ShardControl, ShardDirector, ShardReader, ShardReplication,
    ShardWriter,
};

/// A new term without a number is the one after the shard's, for a server without a coordinator: also
/// the first one, which opens it, those of calls that wait for each other, and none after the last.
#[compio::test]
async fn a_new_term_without_a_number_is_the_next_one() {
    simulate(async |env| {
        let sd = env.shard(1);
        let next = async || sd.new_term(NAMESPACE, None, None).await;
        assert_eq!(next().await.unwrap().term, 0);
        let (first, second) = tokio::join!(next(), next());
        assert_eq!((first.unwrap().term, second.unwrap().term), (1, 2));

        let last = sd.new_term(NAMESPACE, Some(i64::MAX), None).await;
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
        sd.close().await.unwrap();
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
        let err = sd.truncate(NAMESPACE, 1, 0).await.unwrap_err();
        assert!(matches!(err, ShardError::TermInvalid { .. }), "{err}");
        assert_eq!(sd.settled_role().await, Role::Leader);

        // Will step down if the term is correct
        assert_eq!(sd.truncate(NAMESPACE, 2, 0).await.unwrap(), 0);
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
        sd.close().await.unwrap();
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
            let ended = sd.append_entries(NAMESPACE, term, None, requests, replies);
            ended.await
        };
        let install = async |term| {
            let (client, requests, replies) = LocalClient::open(1);
            client.finish().await;
            let ended = sd.install_snapshot(NAMESPACE, term, None, requests, replies);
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
        sd.close().await.unwrap();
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
        sd.new_term(NAMESPACE, Some(1), None).await.unwrap();
        assert_eq!(director.leaders(), 0);
        for term in 1..=3 {
            lead_again(&sd, term).await.unwrap();
            assert_eq!(director.leaders(), 1);
            lead_again(&sd, term).await.unwrap_err();
            assert_eq!(director.leaders(), 1);
            // As a call that goes on after the term
            let held = sd.leader().unwrap();
            sd.new_term(NAMESPACE, Some(term + 1), None).await.unwrap();
            assert_eq!(director.leaders(), 0);
            drop(held);
        }
        lead_again(&sd, 4).await.unwrap();
        let deleted = lead(&env, 2, 1, None).await;
        assert_eq!(director.leaders(), 2);

        sd.truncate(NAMESPACE, 4, INVALID_OFFSET).await.unwrap();
        assert_eq!(director.leaders(), 1);
        lead_again(&sd, 4).await.unwrap();
        assert_eq!(director.leaders(), 2);

        deleted.delete(NAMESPACE, 0).await.unwrap_err();
        assert_eq!(director.leaders(), 2);
        deleted.delete(NAMESPACE, 1).await.unwrap();
        assert_eq!(director.leaders(), 1);
        director.remove(2);
        drop(deleted);
        assert_eq!(director.leaders(), 1);

        // One that steps down before it closes, and one that closes as it leads
        let stepped_down = lead(&env, 4, 1, None).await;
        stepped_down
            .new_term(NAMESPACE, Some(2), None)
            .await
            .unwrap();
        for shard in [stepped_down, sd] {
            shard.close().await.unwrap();
            shard.close().await.unwrap();
        }
        assert_eq!(director.leaders(), 0);
    })
    .await;
}

type Stream<'a> = Pin<Box<dyn Future<Output = Result<(), ShardError>> + 'a>>;

/// The streams of the clients of `sd`: the notifications, the updates of a sequence, and the writes
/// of a client that sends none.
fn streams(sd: &Sd) -> [Stream<'_>; 3] {
    let notifications = async {
        let mut notifications = sd.notifications(None).await?;
        loop {
            notifications.next().await?;
        }
    };
    let updates = async {
        let mut updates = sd.sequence_updates(b"s").await?;
        while updates.next().await.is_some() {}
        Ok(())
    };
    let writes = async {
        let responses = sd.write_stream(stream::pending::<Result<_, ShardError>>());
        responses.try_for_each(async |_| Ok(())).await
    };
    [Box::pin(notifications), Box::pin(updates), Box::pin(writes)]
}

fn assert_wait(streams: &mut [Stream<'_>; 3]) {
    for stream in streams {
        assert!(poll_now(stream.as_mut()).is_pending());
    }
}

/// Checks that `streams` have ended, each as its client hears it.
fn assert_ended(streams: [Stream<'_>; 3]) {
    let [notifications, updates, writes] = streams.map(poll_now);
    let closed = matches!(notifications, Poll::Ready(Err(ShardError::Closed)));
    assert!(closed, "{notifications:?}");
    assert!(matches!(updates, Poll::Ready(Ok(()))), "{updates:?}");
    let role = Role::Leader;
    assert!(
        matches!(&writes, Poll::Ready(Err(ShardError::NotLeader { role: r })) if *r == role),
        "{writes:?}"
    );
}

/// The streams of the clients go on across the terms that the shard leads, and end as it follows
/// another leader, which refuses those that come, as it closes, and as it is deleted. Those that ended
/// don't go on as it leads again.
#[compio::test]
async fn it_ends_the_streams_of_the_clients_as_another_member_leads_and_as_it_closes() {
    simulate(async |env| {
        for (id, is_deleted) in [(1, false), (2, true)] {
            let sd = lead(&env, id, 1, None).await;
            let mut before = streams(&sd);
            let mut unheard = streams(&sd);
            assert_wait(&mut before);
            assert_wait(&mut unheard);
            let config = NewTermConfig {
                notifications_enabled: true,
                ..NewTermConfig::default()
            };
            let fenced = sd.new_term(NAMESPACE, Some(2), Some(config)).await;
            fenced.unwrap();
            assert_wait(&mut before);
            lead_again(&sd, 2).await.unwrap();
            assert_wait(&mut before);

            sd.truncate(NAMESPACE, 2, INVALID_OFFSET).await.unwrap();
            assert_ended(before);
            for refused in streams(&sd) {
                let err = refused.await.unwrap_err();
                let role = Role::Follower;
                assert!(
                    matches!(err, ShardError::NotLeader { role: r } if r == role),
                    "{err}"
                );
            }

            // Those that come now go on until the shard closes, which doesn't wait for the streams
            // of a client that stops reading, as nothing runs them
            lead_again(&sd, 2).await.unwrap();
            assert_ended(unheard);
            let mut after = streams(&sd);
            assert_wait(&mut after);
            let closing = async {
                if is_deleted {
                    sd.delete(NAMESPACE, 2).await
                } else {
                    sd.close().await
                }
            };
            let closed = oxia_rt::timeout(Duration::from_secs(10), closing).await;
            closed.expect("a stream holds the shard").unwrap();
            assert_ended(after);
            for refused in streams(&sd) {
                let err = refused.await.unwrap_err();
                assert!(matches!(err, ShardError::Closed), "{err}");
            }
        }
    })
    .await;
}

/// A stream that ended gives nothing more, though a write committed something for it before.
#[compio::test]
async fn an_ended_stream_gives_nothing_that_was_left() {
    simulate(async |env| {
        let sd = lead(&env, 1, 1, None).await;
        let mut notifications = sd.notifications(None).await.unwrap();
        notifications.next().await.unwrap();
        let mut updates = sd.sequence_updates(b"s").await.unwrap();
        let sequential = PutRequest {
            sequence_key_delta: vec![1],
            partition_key: Some("p".into()),
            ..put("s", "v")
        };
        for _ in 0..3 {
            let request = puts(vec![sequential.clone()]);
            sd.write_and_wait(request).await.unwrap();
        }
        let (first, _) = notifications.next().await.unwrap();
        assert_eq!(first, 0);
        assert!(updates.next().await.is_some());
        sd.write_and_wait(puts(vec![sequential])).await.unwrap();

        sd.new_term(NAMESPACE, Some(2), None).await.unwrap();
        sd.truncate(NAMESPACE, 2, 3).await.unwrap();
        for _ in 0..2 {
            let ended = notifications.next().await;
            assert!(matches!(ended, Err(ShardError::Closed)), "{ended:?}");
            assert_eq!(updates.next().await, None);
        }
        sd.close().await.unwrap();
    })
    .await;
}

/// A shard that closes, or that is deleted, ends the reads of the clients that take no more. They
/// go on while it only changes its role, though it takes no others.
#[compio::test]
async fn it_ends_the_reads_of_the_clients_before_it_closes_its_database() {
    simulate(async |env| {
        for (id, is_deleted) in [(1, false), (2, true)] {
            let sd = lead(&env, id, 1, None).await;
            // Nothing runs it
            let mut read = sd.list(&ListRequestView::default()).await.unwrap();
            sd.new_term(NAMESPACE, Some(2), None).await.unwrap();
            sd.truncate(NAMESPACE, 2, INVALID_OFFSET).await.unwrap();
            let err = sd.reading().await.unwrap_err();
            let role = Role::Follower;
            assert!(
                matches!(err, ShardError::NotLeader { role: r } if r == role),
                "{err}"
            );
            let closing = async {
                if is_deleted {
                    sd.delete(NAMESPACE, 2).await
                } else {
                    sd.close().await
                }
            };
            let closed = oxia_rt::timeout(Duration::from_secs(10), closing).await;
            closed.expect("the read holds the shard").unwrap();
            let err = ShardError::from(read.next().await.unwrap_err());
            assert!(matches!(err, ShardError::Closed), "{err}");
            let err = sd.reading().await.unwrap_err();
            assert!(matches!(err, ShardError::Closed), "{err}");
        }
    })
    .await;
}

#[compio::test]
async fn test_shards_director_open_with_an_invalid_namespace() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.new_term(INVALID_NAMESPACE, Some(1), None)
            .await
            .unwrap_err();
        let err = sd.get_status().await.unwrap_err();
        assert!(matches!(err, ShardError::NotMember), "{err}");
        let err = sd
            .write_and_wait(puts(vec![put("a", "v")]))
            .await
            .unwrap_err();
        let role = Role::NotMember;
        assert!(
            matches!(err, ShardError::NotLeader { role: r } if r == role),
            "{err}"
        );
        sd.close().await.unwrap();
    })
    .await;
}

/// The key sorting of a new term opens the store of a new shard with it.
#[compio::test]
async fn test_shards_director_open_with_the_key_sorting_of_the_term() {
    for (key_sorting, expected) in [
        (Encoder::Natural, ["a/b", "aa"]),
        (Encoder::Hierarchical, ["aa", "a/b"]),
    ] {
        simulate(async |env| {
            let sd = lead(&env, 1, 1, Some(key_sorting)).await;
            sd.write_and_wait(puts(vec![put("aa", "v"), put("a/b", "v")]))
                .await
                .unwrap();
            let request = ListRequestView {
                start_inclusive: b"a",
                end_exclusive: b"z/z/z",
                ..ListRequestView::default()
            };
            let mut keys = Vec::new();
            sd.list_each(&request, async |key: &[u8]| {
                keys.push(String::from_utf8(key.to_vec()).unwrap());
                Ok(())
            })
            .await
            .unwrap();
            assert_eq!(keys, expected, "{key_sorting:?}");
            sd.close().await.unwrap();
        })
        .await;
    }
}

#[compio::test]
async fn test_shards_director_debug() {
    simulate(async |env| {
        let sd = env.shard(1);
        let director = format!("{:?}", env.director);
        assert!(director.contains("Shard { id: 1, .. }"), "{director}");
        sd.close().await.unwrap();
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
    sd.become_leader(NAMESPACE, leadership).await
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
        sd.delete(NAMESPACE, 1).await.unwrap_err();
        env.fs.stop_failing();
        sd.new_term(NAMESPACE, Some(2), None).await.unwrap();
        assert!(poll_now(pin!(stream.next())).is_pending());
        sd.truncate(NAMESPACE, 2, INVALID_OFFSET).await.unwrap();
        let ended = poll_now(pin!(stream.next()));
        assert!(
            matches!(ended, Poll::Ready(Some(Err(ShardError::NotLeader { .. })))),
            "{ended:?}"
        );
        sd.close().await.unwrap();
    })
    .await;
}

/// A shard stays in the namespace where its files opened first. A call that names another one is
/// logged, and goes on in the first, even if it has the files open again after a failure.
#[compio::test]
async fn it_keeps_its_first_namespace() {
    let logs = CapturedLogs::new(tracing::Level::WARN);
    simulate(async |env| {
        let sd = env.shard(1);
        sd.new_term(NAMESPACE, Some(1), None).await.unwrap();
        sd.new_term("other", Some(2), None).await.unwrap();
        env.fs.fail_at(1);
        sd.delete(NAMESPACE, 2).await.unwrap_err();
        env.fs.stop_failing();
        sd.new_term("other", Some(3), None).await.unwrap();
        assert!(!env.wal_dir.0.join("other").exists());
        sd.close().await.unwrap();
    })
    .await;
    let logged = logs.lines("names another namespace");
    assert_eq!(logged.len(), 2, "{logged:?}");
    let named = format!("namespace=\"{NAMESPACE}\" shard=1 called=\"other\"");
    assert!(
        logged.iter().all(|line| line.contains(&named)),
        "{logged:?}"
    );
}
