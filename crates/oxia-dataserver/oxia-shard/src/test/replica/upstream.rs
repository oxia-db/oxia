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

//! The tests of the stream of a leader, from Go's log synchronizer.

use std::cell::RefCell;
use std::future::poll_fn;
use std::task::{Context, Poll};
use std::time::Duration;

use crate::stream::LocalClient;
use oxia_db::kvstore::{self, StoreEnv};
use oxia_db::tests::{CapturedLogs, logged_test};
use oxia_key::compare::Encoder;
use oxia_proto::replication::Append;
use oxia_rt::Runtime;
use roble::sim::SimFs;

use super::*;
use crate::replica::Replica;
use crate::rpc::tests::FakeReplicationRpc;
use crate::wal::INVALID_OFFSET;
use crate::wal::tests::{TempDir, append_all, entry_at, wal_buffer, wal_options};
use crate::{DirectorConfig, ShardEnv};

#[test]
fn test_upstream_duplicate_ack_only_synced() {
    simulate(async |env| {
        env.append_and_sync(0..3).await;
        let upstream = env.upstream();

        env.add_request(cumulative(1)).await;
        assert_eq!(env.get_response().await, 2);

        for offset in 3..5 {
            env.add_request(cumulative(offset)).await;
            assert_eq!(env.get_response().await, offset);
        }
        env.add_request(cumulative(4)).await;
        assert_eq!(env.get_response().await, 4);
        assert_eq!(env.log().last_offset(), 4);
        upstream.close().await;
    });
}

/// The acks that the call has no room for wait for it, and the close of the stream ends
/// them.
#[test]
fn test_upstream_close_ends_the_acks_that_wait_for_room() {
    simulate(async |env| {
        let count = 100;
        env.append_and_sync(0..count).await;
        let upstream = env.upstream();
        let sending = {
            let caller = Rc::clone(&env.caller);
            env.runtime.spawn(async move {
                for offset in 0..count {
                    caller.send(append(offset).encode_to_vec()).await;
                }
            })
        };
        oxia_rt::sleep(Duration::from_millis(100)).await;

        upstream.close().await;
        let acks = env.responses().await;
        assert!(!acks.is_empty());
        assert!(acks.len() < count as usize, "{}", acks.len());
        drop(sending);
    });
}

#[test]
fn test_upstream_reject_gap_on_empty_wal() {
    simulate(async |env| {
        let mut upstream = env.upstream();
        env.add_request(cumulative(5)).await;
        let err = upstream.ended().await.unwrap_err();
        assert!(
            matches!(
                err,
                ShardError::InvalidNextOffset {
                    offset: 5,
                    last: -1
                }
            ),
            "{err}"
        );
        upstream.close().await;
        assert_eq!(env.log().next_entry_offset(), 0);
        assert!(env.responses().await.is_empty());
    });
}

/// A member takes the commit offset of its leader up to what it holds, and remembers it all
/// for the next election.
#[test]
fn test_upstream_commit_offset_advertisement() {
    simulate(async |env| {
        env.append_and_sync(0..2).await;
        let upstream = env.upstream();
        for (advertised, committed) in [(0, 0), (5, 1)] {
            env.add_request(advertisement(advertised)).await;
            env.eventually(|| env.storage.offsets.heard_offset() == advertised)
                .await;
            assert_eq!(env.storage.offsets.commit_offset(), committed);
        }
        // An advertisement alone makes no follower
        assert!(!env.joined.get());
        upstream.close().await;
        assert!(env.responses().await.is_empty());
    });
}

/// The first entry of a log is chained after the CRC that the leader sends with it: the
/// member has neither the entry before it nor its CRC.
#[test]
fn test_upstream_chains_the_first_entry_after_the_crc_of_the_leader() {
    simulate(async |env| {
        env.log().start_at(10, 0).await.unwrap();
        let upstream = env.upstream();
        for offset in 10..50 {
            let request = Append {
                previous_entry_crc: Some(1234),
                ..cumulative(offset)
            };
            env.add_request(request).await;
            assert_eq!(env.get_response().await, offset);
        }
        assert!(env.joined.get());
        let log = env.log();
        let first = entry_at(&log, 10).await;
        assert_eq!(first.meta().previous_checksum, Some(1234));
        let second = entry_at(&log, 11).await;
        assert_eq!(second.meta().previous_checksum, first.meta().checksum);
        upstream.close().await;
    });
}

#[test]
fn test_upstream_ends_once_the_leader_has_sent_every_entry() {
    simulate(async |env| {
        let mut upstream = env.upstream();
        env.caller.finish().await;
        upstream.ended().await.unwrap();
        assert!(upstream.replica.has_ended());
        upstream.close().await;
    });
}

#[test]
fn test_upstream_fails_when_an_ack_fails() {
    for offset in [3, 1] {
        simulate(async move |mut env| {
            env.append_and_sync(0..3).await;
            let mut upstream = env.upstream();
            env.add_request(append(offset)).await;
            env.drop_caller();
            let err = upstream.ended().await.unwrap_err();
            assert!(matches!(err, ShardError::StreamEnded), "{err}");
            upstream.close().await;
        });
    }
}

/// An append that fails ends the stream with its error, and acks nothing.
#[test]
fn test_upstream_fails_when_an_append_fails() {
    simulate(async |env| {
        env.append_and_sync(0..1).await;
        let mut upstream = env.upstream();
        env.log().close().await.unwrap();
        // Two appends in flight: the second goes with the first that fails
        for offset in 1..3 {
            env.add_request(append(offset)).await;
        }
        let err = upstream.ended().await.unwrap_err();
        let closed = ShardError::Log(fanwal::Error::Closed);
        assert_eq!(err.to_string(), closed.to_string());
        upstream.close().await;
        assert!(env.responses().await.is_empty());
    });
}

/// The entries in flight are durable, or dropped, once the stream is closed: the log ends
/// where the member says it does, and the stream that takes its place acks those that the
/// leader sends again.
#[test]
fn test_upstream_close_waits_for_the_entries_in_flight() {
    simulate(async |env| {
        let upstream = env.upstream();
        for offset in 0..5 {
            env.add_request(append(offset)).await;
        }
        let log = env.log();
        while log.next_entry_offset() == 0 {
            yield_now().await;
        }
        assert_eq!(log.head_offset(), 0);
        upstream.close().await;
        assert!(log.head_offset() > 0);
        assert_eq!(log.next_entry_offset(), log.head_offset());
    });
}

#[test]
fn test_upstream_logs_requests_at_debug_level() {
    simulate(async move |env| {
        let logs = CapturedLogs::new(tracing::Level::DEBUG);
        let upstream = env.upstream();
        for _ in 0..2 {
            env.add_request(append(0)).await;
            assert_eq!(env.get_response().await, 0);
        }
        env.add_request(advertisement(0)).await;
        env.eventually(|| env.storage.offsets.heard_offset() == 0)
            .await;
        upstream.close().await;
        let logs = logs.lines("oxia_shard::replica::upstream");
        for message in [
            "Add entry",
            "Ignoring duplicated entry",
            "Received commit-offset advertisement",
        ] {
            assert!(logs.iter().any(|line| line.contains(message)), "{logs:#?}");
        }
    });
}

#[test]
fn test_upstream_rejects_another_term_and_undecodable_messages() {
    simulate(async |env| {
        let mut upstream = env.upstream();
        env.add_request(Append {
            term: 2,
            ..Append::default()
        })
        .await;
        let err = upstream.ended().await.unwrap_err();
        assert!(
            matches!(
                err,
                ShardError::InvalidTerm {
                    term: 2,
                    current: 1
                }
            ),
            "{err}"
        );
        upstream.close().await;
    });
    simulate(async |env| {
        let mut upstream = env.upstream();
        env.caller.send(&[0xff][..]).await;
        let err = upstream.ended().await.unwrap_err();
        assert!(matches!(err, ShardError::InvalidMessage(_)), "{err}");
        upstream.close().await;
    });
}

/// Lets the other tasks run, once each.
async fn yield_now() {
    let mut yielded = false;
    let ready = |cx: &mut Context<'_>| {
        if std::mem::replace(&mut yielded, true) {
            return Poll::Ready(());
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    };
    poll_fn(ready).await;
}

/// The messages that wait for either end of the call.
const AHEAD: usize = 16;

/// A follower in term 1, and a call of its leader.
struct Env {
    runtime: Runtime,
    storage: Storage<SimFs, FakeReplicationRpc>,
    /// Whether the member has something of the leader.
    joined: Rc<Cell<bool>>,
    caller: Rc<LocalClient>,
    end: RefCell<Option<Stream>>,
}

/// The stream of the call, served.
struct Serving {
    replica: Replica,
    ended: Promise<Result<(), ShardError>>,
}

impl Serving {
    async fn ended(&mut self) -> Result<(), ShardError> {
        (&mut self.ended).await.unwrap()
    }

    async fn close(self) {
        self.replica.close().await;
    }
}

impl Env {
    fn log(&self) -> fanwal::Log {
        self.storage.log.clone()
    }

    fn upstream(&self) -> Serving {
        let stream = self.end.borrow_mut().take().unwrap();
        let (storage, joined) = (self.storage.clone(), Rc::clone(&self.joined));
        let (upstream, ended) = Upstream::new(CancellationToken::new(), storage, joined, stream);
        Serving {
            replica: Replica::Upstream(upstream),
            ended,
        }
    }

    async fn append_and_sync(&self, offsets: std::ops::Range<i64>) {
        append_all(&self.log(), offsets.map(entry)).await;
    }

    async fn add_request(&self, append: Append) {
        self.caller.send(append.encode_to_vec()).await;
    }

    async fn get_response(&self) -> i64 {
        let message = self.caller.next().await.expect("an ack");
        Ack::decode_from_slice(&message).unwrap().offset
    }

    /// The acks that the stream sent, once it ended.
    async fn responses(&self) -> Vec<i64> {
        let mut acks = Vec::new();
        while let Some(message) = self.caller.next().await {
            acks.push(Ack::decode_from_slice(&message).unwrap().offset);
        }
        acks
    }

    fn drop_caller(&mut self) {
        self.caller = Rc::new(LocalClient::open(AHEAD).0);
    }

    async fn eventually(&self, condition: impl Fn() -> bool) {
        for _ in 0..1000 {
            if condition() {
                return;
            }
            oxia_rt::sleep(Duration::from_millis(1)).await;
        }
        panic!("the condition never held");
    }
}

fn entry(offset: i64) -> LogEntry {
    LogEntry {
        term: 1,
        offset,
        value: b"v".to_vec(),
        ..LogEntry::default()
    }
}

/// The entry of `offset`, whose leader has committed none.
fn append(offset: i64) -> Append {
    Append {
        term: 1,
        entry: entry(offset).into(),
        commit_offset: INVALID_OFFSET,
        ..Append::default()
    }
}

/// The entry of `offset`, of a leader that takes an ack for the entries before it too.
fn cumulative(offset: i64) -> Append {
    Append {
        cumulative_acks_supported: true,
        ..append(offset)
    }
}

fn advertisement(commit_offset: i64) -> Append {
    Append {
        term: 1,
        commit_offset,
        cumulative_acks_supported: true,
        ..Append::default()
    }
}

fn simulate(test: impl AsyncFn(Env) + Clone + Sync + 'static) {
    logged_test(move |runtime| {
        let test = test.clone();
        async move {
            let wal_dir = TempDir::new("upstream");
            let kv = kvstore::Factory::new(
                StoreEnv::new(SimFs::new(), runtime.clone()),
                kvstore::FactoryOptions {
                    data_dir: "data".into(),
                    cache_size_mb: 1,
                    use_wal: false,
                    sync_data: false,
                },
            );
            let config = DirectorConfig {
                runtime: runtime.clone(),
                kv_factory: Rc::new(kv),
                wal_options: wal_options(&wal_dir.0),
                wal_buffer: wal_buffer(),
                rpc: Rc::default(),
                checksum_interval: None,
            };
            let env = ShardEnv::new("test", 0, Rc::new(config), CancellationToken::new());
            let opened = Storage::open(Rc::new(env), Some(Encoder::Hierarchical)).await;
            let mut storage = opened.unwrap();
            storage.term = 1;
            let (caller, requests, replies) = LocalClient::open(AHEAD);
            test(Env {
                runtime,
                storage: storage.clone(),
                joined: Rc::default(),
                caller: Rc::new(caller),
                end: RefCell::new(Some(Stream { requests, replies })),
            })
            .await;
            // A test may have closed the log
            let _ = storage.close().await;
        }
    });
}
