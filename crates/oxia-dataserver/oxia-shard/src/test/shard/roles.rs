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

use std::cell::RefCell;
use std::future::pending;
use std::path::Path;
use std::rc::Rc;
use std::task::Poll;
use std::time::Duration;

use crate::replication::LocalClient;
use oxia_db::tests::{poll_now, put, puts};
use oxia_db::{INVALID_OFFSET, INVALID_TERM};
use oxia_error::ProtocolError;
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::ListRequestView;
use roble::sim::SimFs;

use crate::director::tests::{INVALID_NAMESPACE, NAMESPACE, Sd, lead, simulate};
use crate::error::ShardError;
use crate::{
    EndOnClose, Keys, Leadership, ReadInProgress, Role, Shard, ShardDirector, ShardReader,
};

/// A shard has its checkpoint and its commit offset in every role.
#[compio::test]
async fn test_shards_director_routes_checkpoint_and_commit_offset_to_the_shard() {
    simulate(async |env| {
        // A shard led here, with two entries
        let led = lead(&env, 1, 1, None).await;
        for key in ["a", "b"] {
            led.write_and_wait(puts(vec![put(key, "v")])).await.unwrap();
        }
        assert_eq!(led.commit_offset().await.unwrap(), 1);
        let checkpoint = led.checkpoint().await.unwrap();
        let databases = env.director.databases();
        let files = checkpoint.snapshot.base_path();
        let state = databases.read_checkpoint(files).await.unwrap();
        assert_eq!(state.applied_offset, 1);
        checkpoint.snapshot.close().await.unwrap();
        let dir = led
            .with_database(checkpoint.generation, async |dir: &Path| dir.to_owned())
            .await
            .unwrap();
        assert_eq!(dir, databases.dir(NAMESPACE, 1));

        // A shard followed here, with no entry yet
        let followed = env.shard(2);
        followed.new_term(NAMESPACE, 1, None).await.unwrap();
        assert_eq!(followed.commit_offset().await.unwrap(), INVALID_OFFSET);
        let checkpoint = followed.checkpoint().await.unwrap();
        checkpoint.snapshot.close().await.unwrap();
        followed
            .with_database(checkpoint.generation, async |_: &Path| {})
            .await
            .unwrap();

        // A shard not hosted here
        let absent = env.shard(3);
        let err = absent.commit_offset().await.unwrap_err();
        assert!(matches!(err, ShardError::NotMember), "{err}");
        let err = absent.checkpoint().await.unwrap_err();
        assert!(matches!(err, ShardError::NotMember), "{err}");
        let err = absent
            .with_database(0, async |_: &Path| {})
            .await
            .unwrap_err();
        assert!(matches!(err, ShardError::NotMember), "{err}");
        assert_eq!(
            ProtocolError::from_status(&err.into()),
            Some(ProtocolError::NodeIsNotMember)
        );

        for shard in [led, followed, absent] {
            shard.close().await.unwrap();
        }
    })
    .await;
}

/// A leader steps down for a call of another leader of its term, and of no other term. The
/// log and the database stay open meanwhile.
#[compio::test]
async fn test_shards_director_get_or_create_follower() {
    simulate(async |env| {
        let sd = lead(&env, 1, 2, None).await;
        assert_eq!((sd.role().await, sd.term().await), (Role::Leader, 2));
        sd.write_and_wait(puts(vec![put("a", "v")])).await.unwrap();

        // Should fail if the term is wrong
        let err = sd.truncate(NAMESPACE, 1, 0).await.unwrap_err();
        assert!(matches!(err, ShardError::InvalidTerm { .. }), "{err}");
        assert_eq!(sd.role().await, Role::Leader);

        // Will step down if the term is correct
        assert_eq!(sd.truncate(NAMESPACE, 2, 0).await.unwrap(), 0);
        assert_eq!((sd.role().await, sd.term().await), (Role::Follower, 2));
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
        assert_eq!(sd.role().await, Role::Leader);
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
            assert!(matches!(err, ShardError::InvalidTerm { .. }), "{err}");
        }
        let err = lead_again(&sd, 2).await.unwrap_err();
        let role = Role::Leader;
        assert!(
            matches!(err, ShardError::InvalidStatus { role: r } if r == role),
            "{err}"
        );
        assert_eq!(sd.role().await, Role::Leader);

        for term in [2, INVALID_TERM] {
            replicate(term).await.unwrap();
            assert_eq!((sd.role().await, sd.term().await), (Role::Fenced, 2));
            lead_again(&sd, 2).await.unwrap();
            install(term).await.unwrap();
            assert_eq!((sd.role().await, sd.term().await), (Role::Fenced, 2));
            lead_again(&sd, 2).await.unwrap();
        }
        assert_eq!(sd.value_of(b"a").await.as_deref(), Some(&b"v"[..]));
        sd.close().await.unwrap();
    })
    .await;
}

/// The slot counts a shard while it leads, once, whatever ends it: a new term, another leader, a
/// deletion, a close, or the drop of a shard that nothing closes, as when its slot fails.
#[compio::test]
async fn it_counts_the_shards_that_lead() {
    simulate(async |env| {
        let director = Rc::clone(&env.director);
        let sd = env.shard(1);
        sd.new_term(NAMESPACE, 1, None).await.unwrap();
        assert_eq!(director.leaders(), 0);
        for term in 1..=3 {
            lead_again(&sd, term).await.unwrap();
            assert_eq!(director.leaders(), 1);
            lead_again(&sd, term).await.unwrap_err();
            assert_eq!(director.leaders(), 1);
            sd.new_term(NAMESPACE, term + 1, None).await.unwrap();
            assert_eq!(director.leaders(), 0);
        }
        lead_again(&sd, 4).await.unwrap();
        let deleted = lead(&env, 2, 1, None).await;
        let dropped = lead(&env, 3, 1, None).await;
        assert_eq!(director.leaders(), 3);

        sd.truncate(NAMESPACE, 4, INVALID_OFFSET).await.unwrap();
        assert_eq!(director.leaders(), 2);
        lead_again(&sd, 4).await.unwrap();
        assert_eq!(director.leaders(), 3);

        deleted.delete(NAMESPACE, 0).await.unwrap_err();
        assert_eq!(director.leaders(), 3);
        deleted.delete(NAMESPACE, 1).await.unwrap();
        assert_eq!(director.leaders(), 2);
        director.remove(2);
        drop(deleted);
        assert_eq!(director.leaders(), 2);

        director.remove(3);
        drop(dropped);
        assert_eq!(director.leaders(), 1);

        // One that steps down before it closes, and one that closes as it leads
        let stepped_down = lead(&env, 4, 1, None).await;
        stepped_down.new_term(NAMESPACE, 2, None).await.unwrap();
        for shard in [stepped_down, sd] {
            shard.close().await.unwrap();
            shard.close().await.unwrap();
        }
        assert_eq!(director.leaders(), 0);
    })
    .await;
}

/// The streams of the clients go on across the terms that the shard leads, and end as it follows
/// another leader, which refuses those that come, as it closes, and as it is deleted.
#[compio::test]
async fn it_ends_the_streams_of_the_clients_as_another_member_leads_and_as_it_closes() {
    simulate(async |env| {
        for (id, is_deleted) in [(1, false), (2, true)] {
            let sd = lead(&env, id, 1, None).await;
            assert_eq!(sd.while_leading(async { 7 }).await.unwrap(), Some(7));
            let mut stream = Box::pin(sd.while_leading(pending::<()>()));
            assert!(poll_now(stream.as_mut()).is_pending());
            sd.new_term(NAMESPACE, 2, None).await.unwrap();
            lead_again(&sd, 2).await.unwrap();
            assert!(poll_now(stream.as_mut()).is_pending());

            sd.truncate(NAMESPACE, 2, INVALID_OFFSET).await.unwrap();
            assert!(matches!(poll_now(stream), Poll::Ready(Ok(None))));
            let err = sd.while_leading(pending::<()>()).await.unwrap_err();
            let role = Role::Follower;
            assert!(
                matches!(err, ShardError::NotLeader { role: r } if r == role),
                "{err}"
            );

            // One that comes now goes on until the shard closes, which doesn't wait for the
            // stream of a client that stops reading, as nothing runs it
            lead_again(&sd, 2).await.unwrap();
            let mut stream = Box::pin(sd.while_leading(pending::<()>()));
            assert!(poll_now(stream.as_mut()).is_pending());
            let closing = async {
                if is_deleted {
                    sd.delete(NAMESPACE, 2).await
                } else {
                    sd.close().await
                }
            };
            let closed = oxia_rt::timeout(Duration::from_secs(10), closing).await;
            closed.expect("the stream holds the shard").unwrap();
            assert!(matches!(poll_now(stream), Poll::Ready(Ok(None))));
            let err = sd.while_leading(pending::<()>()).await.unwrap_err();
            assert!(matches!(err, ShardError::Closed), "{err}");
        }
    })
    .await;
}

/// The read of a client that takes none of its results: nothing runs it, and it has a cursor.
struct StalledRead(RefCell<Option<(Keys<SimFs>, EndOnClose)>>);

impl StalledRead {
    async fn of(sd: &Sd) -> Rc<Self> {
        let read = Rc::new(StalledRead(RefCell::new(None)));
        let ends = sd.end_on_close(Rc::clone(&read) as Rc<dyn ReadInProgress>);
        let keys = sd.list(&ListRequestView::default()).await.unwrap();
        read.0.replace(Some((keys, ends.unwrap())));
        read
    }

    fn goes_on(&self) -> bool {
        self.0.borrow().is_some()
    }
}

impl ReadInProgress for StalledRead {
    fn end(&self) {
        self.0.take();
    }
}

/// A shard that closes, or that is deleted, ends the reads of the clients that take no more. They
/// go on while it only changes its role, though it takes no others.
#[compio::test]
async fn it_ends_the_reads_of_the_clients_before_it_closes_its_database() {
    simulate(async |env| {
        for (id, is_deleted) in [(1, false), (2, true)] {
            let sd = lead(&env, id, 1, None).await;
            let read = StalledRead::of(&sd).await;
            sd.new_term(NAMESPACE, 2, None).await.unwrap();
            sd.truncate(NAMESPACE, 2, INVALID_OFFSET).await.unwrap();
            let other: Rc<dyn ReadInProgress> = Rc::<StalledRead>::clone(&read);
            let err = sd.end_on_close(Rc::clone(&other)).unwrap_err();
            let role = Role::Follower;
            assert!(
                matches!(err, ShardError::NotLeader { role: r } if r == role),
                "{err}"
            );
            assert!(read.goes_on());

            let closing = async {
                if is_deleted {
                    sd.delete(NAMESPACE, 2).await
                } else {
                    sd.close().await
                }
            };
            let closed = oxia_rt::timeout(Duration::from_secs(10), closing).await;
            closed.expect("the read holds the shard").unwrap();
            assert!(!read.goes_on());
            let err = sd.end_on_close(other).unwrap_err();
            assert!(matches!(err, ShardError::Closed), "{err}");
        }
    })
    .await;
}

#[compio::test]
async fn test_shards_director_open_with_an_invalid_namespace() {
    simulate(async |env| {
        let sd = env.shard(1);
        sd.new_term(INVALID_NAMESPACE, 1, None).await.unwrap_err();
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
        assert!(director.contains("ShardHandle { id: 1, .. }"), "{director}");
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
