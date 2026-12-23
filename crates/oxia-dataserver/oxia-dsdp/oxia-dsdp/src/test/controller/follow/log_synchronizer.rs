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

use oxia_proto::replication::Append;
use roble::sim::SimFs;

use super::*;
use oxia_db::tests::{CapturedLogs, logged_test};
use oxia_dsapi::stream::LocalClient;
use oxia_wal::{self as wal, CommitOffsetProvider, INVALID_OFFSET, WalError};

#[test]
fn test_log_synchronizer_duplicate_ack_only_synced() {
    simulate(async |env| {
        env.append_and_sync(0..3).await;
        let ls = env.log_synchronizer(2);

        env.add_request(Append {
            term: 1,
            entry: entry(1).into(),
            commit_offset: INVALID_OFFSET,
            cumulative_acks_supported: true,
            ..Append::default()
        })
        .await;
        assert_eq!(env.get_response().await, 2);

        for offset in 3..5 {
            env.wal.append_async(&entry(offset), None).await.unwrap();
        }
        env.last_appended_offset.set(4);
        env.add_request(Append {
            term: 1,
            entry: entry(4).into(),
            commit_offset: INVALID_OFFSET,
            cumulative_acks_supported: true,
            ..Append::default()
        })
        .await;
        assert_eq!(env.get_response().await, 4);
        assert_eq!(env.wal.last_offset(), 4);
        ls.close().await;
    });
}

/// The acks of a sync that takes more than the call has room for wait for it:
/// the close of the synchronizer ends them.
#[test]
fn test_log_synchronizer_close_ends_the_acks_that_wait_for_room() {
    simulate(async |env| {
        let count = 10_000;
        for offset in 0..count {
            env.wal.append_async(&entry(offset), None).await.unwrap();
        }
        let ls = env.log_synchronizer(count - 1);
        env.add_request(Append {
            term: 1,
            entry: entry(count - 1).into(),
            commit_offset: INVALID_OFFSET,
            ..Append::default()
        })
        .await;
        env.runtime.sleep(Duration::from_secs(1)).await;
        assert_eq!(env.wal.last_offset(), count - 1);

        ls.close().await;
        let acks = env.responses().await;
        assert!(!acks.is_empty());
        assert!(acks.len() < count as usize, "{}", acks.len());
    });
}

#[test]
fn test_log_synchronizer_reject_gap_on_empty_wal() {
    simulate(async |env| {
        let ls = env.log_synchronizer(INVALID_OFFSET);
        env.add_request(Append {
            term: 1,
            entry: entry(5).into(),
            commit_offset: INVALID_OFFSET,
            cumulative_acks_supported: true,
            ..Append::default()
        })
        .await;
        let err = ls.sync().await.unwrap_err();
        assert!(
            matches!(
                err,
                FollowerError::InvalidNextOffset {
                    offset: 5,
                    last: -1
                }
            ),
            "{err}"
        );
        ls.close().await;
        assert_eq!(env.wal.last_offset(), INVALID_OFFSET);
        assert_eq!(env.last_appended_offset.get(), INVALID_OFFSET);
        assert!(env.responses().await.is_empty());
    });
}

#[test]
fn test_log_synchronizer_commit_offset_advertisement() {
    simulate(async |env| {
        env.append_and_sync(0..1).await;
        let ls = env.log_synchronizer(0);
        env.add_request(Append {
            term: 1,
            commit_offset: 0,
            cumulative_acks_supported: true,
            ..Append::default()
        })
        .await;
        env.state_applier_cond.notified().await;
        assert_eq!(env.advertised_commit_offset.get(), 0);
        assert_eq!(env.last_appended_offset.get(), 0);
        ls.close().await;
        assert!(env.responses().await.is_empty());
    });
}

#[test]
fn test_log_synchronizer_keeps_the_wal_crc_of_the_entries() {
    simulate(async |env| {
        let ls = env.log_synchronizer(9);
        for offset in 10..50 {
            let mut entry = entry(offset);
            entry.value = format!("value-{offset}").into_bytes();
            env.add_request(Append {
                term: 1,
                entry: entry.into(),
                commit_offset: 9,
                previous_entry_crc: Some(1234),
                cumulative_acks_supported: true,
                ..Append::default()
            })
            .await;
            assert_eq!(env.get_response().await, offset);
        }
        let mut reader = env.wal.reader(9).unwrap();
        let mut buf = Vec::new();
        for offset in 10..50 {
            let record = reader.read_next(&mut buf).await.unwrap();
            let (kept, _) = ls.appended.borrow_mut().take(offset);
            let kept = kept.unwrap_or_else(|| panic!("take of offset {offset}"));
            assert_eq!(kept.entry_crc, record.payload_crc, "offset {offset}");
        }
        ls.close().await;
    });
}

#[test]
fn test_log_synchronizer_sync_ends_on_nil_request() {
    simulate(async |env| {
        let ls = env.log_synchronizer(INVALID_OFFSET);
        env.caller.finish().await;
        ls.sync().await.unwrap();
        ls.close().await;
    });
}

#[test]
fn test_log_synchronizer_sync_fails_when_ack_fails() {
    for offset in [3, 1] {
        simulate(async move |mut env| {
            env.append_and_sync(0..3).await;
            let ls = env.log_synchronizer(2);
            env.add_request(Append {
                term: 1,
                entry: entry(offset).into(),
                commit_offset: INVALID_OFFSET,
                ..Append::default()
            })
            .await;
            env.drop_caller();
            assert!(matches!(ls.sync().await, Err(FollowerError::Canceled)));
            ls.close().await;
        });
    }
}

#[test]
fn test_log_synchronizer_sync_fails_when_append_fails() {
    simulate(async |env| {
        let ls = env.log_synchronizer(INVALID_OFFSET);
        env.wal.close().await.unwrap();
        env.add_request(Append {
            term: 1,
            entry: entry(0).into(),
            commit_offset: INVALID_OFFSET,
            ..Append::default()
        })
        .await;
        let err = ls.sync().await.unwrap_err();
        assert!(matches!(err, FollowerError::Wal(WalError::Closed)), "{err}");
        ls.close().await;
        assert_eq!(env.wal.last_offset(), INVALID_OFFSET);
        assert!(env.responses().await.is_empty());
    });
}

#[test]
fn test_log_synchronizer_logs_requests_at_debug_level() {
    simulate(async move |env| {
        let logs = CapturedLogs::new(tracing::Level::DEBUG);
        let ls = env.log_synchronizer(INVALID_OFFSET);
        let append = Append {
            term: 1,
            entry: entry(0).into(),
            commit_offset: INVALID_OFFSET,
            ..Append::default()
        };
        env.add_request(append.clone()).await;
        assert_eq!(env.get_response().await, 0);
        env.add_request(append).await;
        assert_eq!(env.get_response().await, 0);
        env.add_request(Append {
            term: 1,
            commit_offset: 0,
            ..Append::default()
        })
        .await;
        while env.advertised_commit_offset.get() != 0 {
            env.runtime.sleep(Duration::from_millis(1)).await;
        }
        ls.close().await;
        let logs = logs.lines("log_synchronizer");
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
fn test_log_synchronizer_rejects_another_term_and_undecodable_messages() {
    simulate(async |env| {
        let ls = env.log_synchronizer(INVALID_OFFSET);
        env.add_request(Append {
            term: 2,
            ..Append::default()
        })
        .await;
        let err = ls.sync().await.unwrap_err();
        assert!(
            matches!(
                err,
                FollowerError::InvalidTerm {
                    term: 2,
                    current: 1
                }
            ),
            "{err}"
        );
        ls.close().await;
    });
    simulate(async |env| {
        let ls = env.log_synchronizer(INVALID_OFFSET);
        env.caller.send(&[0xff][..]).await;
        let err = ls.sync().await.unwrap_err();
        assert!(matches!(err, FollowerError::InvalidMessage(_)), "{err}");
        ls.close().await;
    });
}

/// The messages that wait for either end of the call.
const AHEAD: usize = 16;

struct Env {
    runtime: Runtime,
    wal: Rc<Wal<SimFs>>,
    advertised_commit_offset: Rc<Cell<i64>>,
    last_appended_offset: Rc<Cell<i64>>,
    state_applier_cond: Rc<Notify>,
    caller: LocalClient,
    end: RefCell<Option<(Requests, Replies)>>,
}

impl Env {
    fn log_synchronizer(&self, last_appended_offset: i64) -> Rc<LogSynchronizer<SimFs>> {
        self.last_appended_offset.set(last_appended_offset);
        let (requests, replies) = self.end.borrow_mut().take().unwrap();
        LogSynchronizer::new(LogSynchronizerParams {
            namespace: "test".into(),
            shard: 0,
            term: 1,
            runtime: self.runtime.clone(),
            wal: Rc::clone(&self.wal),
            advertised_commit_offset: Rc::clone(&self.advertised_commit_offset),
            last_appended_offset: Rc::clone(&self.last_appended_offset),
            state_applier_cond: Rc::clone(&self.state_applier_cond),
            requests,
            replies,
            on_append: Box::new(|| {}),
            write_latency: Rc::new(oxia_metrics::new_latency_histogram(
                "oxia_test_log_synchronizer",
                "test",
                &[],
            )),
        })
    }

    async fn append_and_sync(&self, offsets: std::ops::Range<i64>) {
        for offset in offsets {
            self.wal.append(&entry(offset)).await.unwrap();
        }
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
        self.caller = LocalClient::open(AHEAD).0;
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

struct NoProvider;

impl CommitOffsetProvider for NoProvider {
    fn commit_offset(&self) -> i64 {
        INVALID_OFFSET
    }

    async fn flush_database(&self) -> Result<(), Box<dyn std::error::Error>> {
        Ok(())
    }
}

fn simulate(test: impl AsyncFn(Env) + Clone + Sync + 'static) {
    logged_test(move |runtime| {
        let test = test.clone();
        async move {
            let factory = wal::Factory::new(
                SimFs::new(),
                runtime.clone(),
                wal::FactoryOptions {
                    base_dir: "wal".into(),
                    log: wal::Options {
                        segment_size: 256,
                        sync_data: true,
                    },
                    ..wal::FactoryOptions::default()
                },
            );
            let (caller, requests, replies) = LocalClient::open(AHEAD);
            let wal = factory.new_wal("test", 0, NoProvider).await.unwrap();
            let env = Env {
                runtime,
                wal: Rc::clone(&wal),
                advertised_commit_offset: Rc::new(Cell::new(INVALID_OFFSET)),
                last_appended_offset: Rc::new(Cell::new(INVALID_OFFSET)),
                state_applier_cond: Rc::new(Notify::new()),
                caller,
                end: RefCell::new(Some((requests, replies))),
            };
            test(env).await;
            let _ = wal.close().await;
        }
    });
}
