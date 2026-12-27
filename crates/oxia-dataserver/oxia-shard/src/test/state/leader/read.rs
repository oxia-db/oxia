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

//! The tests of the reads.

#![cfg_attr(target_env = "msvc", allow(dead_code, unused_imports))]

use buffa::Message;
use oxia_proto::io::oxia::proto::v1::{GetResponse, GetSequenceUpdatesRequestView, ReadRequest};
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;
use std::task::Poll;
use std::time::Duration;

use oxia_db::tests::{get_value, poll_now, put, puts};

use super::fixtures::{Env, Lc, SHARD, simulate};
use super::requests::{
    become_leader, become_leader_request, become_leader_with, capture_logs_at, head, list,
    new_term, new_term_with_features, range_scan, read_all, read_one, scanned_keys, write,
};
use crate::error::ShardError;
use crate::state::leader::session::tests::{close_session, create_session};
use crate::{Role, Shard, ShardSession, ShardWriter};
use buffa::MessageView;
use oxia_db::{DatabaseReader, DbError, Factory, FactoryConfig, INVALID_OFFSET};
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{ListRequestView, RangeScanRequestView, ReadRequestView};
use oxia_proto::replication::Feature;
use oxia_rt::{JoinHandle, spawn};
use std::cell::Cell;
use std::rc::Rc;
use tokio::sync::oneshot;

/// A read allocates as many bytes as the same read of the database, however many
/// gets it has (D39): the first two grow the buffers, which the ones after them
/// reuse. Not in the Go tests.
#[compio::test]
#[cfg(not(target_env = "msvc"))]
async fn test_leader_controller_read_allocations() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let value = "v".repeat(1024);
        let keys = ["/a", "/b", "/c", "/d"];
        lc.write_and_wait(puts(keys.map(|key| put(key, &value)).into()))
            .await
            .unwrap();
        let gets = Vec::from(keys.map(get_value));
        assert_eq!(read_all(&lc, gets.clone()).await.unwrap().len(), 4);

        let db = lc.db().await.unwrap();
        let read = |count: usize| {
            let request = ReadRequest {
                shard: Some(SHARD),
                gets: gets[..count].to_vec(),
                ..ReadRequest::default()
            };
            let bytes = request.encode_to_vec();
            let view = ReadRequestView::decode_view(&bytes).unwrap();
            let mut found = 0;
            let (read_n, read) = allocated_bytes(|| {
                poll_now(lc.read_each(&view, async |response: &GetResponse| {
                    assert_eq!(response.value.as_deref(), Some(value.as_bytes()));
                    found += 1;
                    Ok(())
                }))
            });
            assert!(matches!(read, Poll::Ready(Ok(()))));
            assert_eq!(found, count);
            let (db_n, read) = allocated_bytes(|| {
                poll_now(async {
                    let mut gets = db.read(&view);
                    while gets.next().await?.is_some() {}
                    Ok::<_, DbError>(())
                })
            });
            assert!(matches!(read, Poll::Ready(Ok(()))));
            assert_eq!(read_n, db_n);
            read_n
        };
        assert_eq!(read(2), read(4));
        drop(db);
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_list() {
    simulate(async |env| {
        let features = [Feature::FEATURE_RANGE_END_INCLUSIVE];
        let lc = env.leader_with(Encoder::Hierarchical, &features).await;
        let keys = ["/a", "/b", "/c", "/d"];
        lc.write_and_wait(puts(keys.iter().map(|key| put(*key, "0")).collect()))
            .await
            .unwrap();

        assert_eq!(list(&lc, "/a", "/c", false).await, ["/a", "/b"]);
        assert!(list(&lc, "/y", "/z", false).await.is_empty());
        assert_eq!(list(&lc, "/a", "/c", true).await, ["/a", "/b", "/c"]);
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_range_scan() {
    simulate(async |env| {
        let features = [Feature::FEATURE_RANGE_END_INCLUSIVE];
        let lc = env.leader_with(Encoder::Hierarchical, &features).await;
        let keys = ["/a", "/b", "/c", "/d"];
        lc.write_and_wait(puts(keys.iter().map(|key| put(*key, "0")).collect()))
            .await
            .unwrap();

        let results = scanned_keys(range_scan(&lc, "/a", "/c", false).await);
        assert_eq!(results, ["/a", "/b"]);
        assert!(range_scan(&lc, "/y", "/z", false).await.is_empty());
        let results = scanned_keys(range_scan(&lc, "/a", "/c", true).await);
        assert_eq!(results, ["/a", "/b", "/c"]);
        lc.close().await.unwrap();
    })
    .await;
}

/// A scan of the keys allocates as many bytes as the same scan of the database,
/// however many records it has (D39): the first two grow the buffers, which the
/// ones after them reuse. Not in the Go tests.
#[compio::test]
#[cfg(not(target_env = "msvc"))]
async fn test_leader_controller_range_scan_allocations() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let value = "v".repeat(1024);
        // A scan reads ahead: the last two keep it off the internal keys, which are longer
        let keys = ["/a", "/b", "/c", "/d", "/e", "/f"];
        lc.write_and_wait(puts(keys.map(|key| put(key, &value)).into()))
            .await
            .unwrap();
        assert_eq!(range_scan(&lc, "/a", "/g", false).await.len(), 6);

        let db = lc.db().await.unwrap();
        let scan = |end: &str, count: usize| {
            let request = RangeScanRequestView {
                start_inclusive: b"/a",
                end_exclusive: end.as_bytes(),
                ..RangeScanRequestView::default()
            };
            let mut scanned = 0;
            let (scan_n, scan) = allocated_bytes(|| {
                poll_now(lc.scan_each(&request, async |record: &GetResponse| {
                    assert_eq!(record.value.as_deref(), Some(value.as_bytes()));
                    scanned += 1;
                    Ok(())
                }))
            });
            assert!(matches!(scan, Poll::Ready(Ok(()))));
            assert_eq!(scanned, count);
            let (db_n, scan) = allocated_bytes(|| {
                poll_now(async {
                    let mut records = db.range_scan(&request).await?;
                    while records.next().await?.is_some() {}
                    Ok::<_, DbError>(())
                })
            });
            assert!(matches!(scan, Poll::Ready(Ok(()))));
            assert_eq!(scan_n, db_n);
            scan_n
        };
        assert_eq!(scan("/c", 2), scan("/e", 4));
        drop(db);
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_close_waits_for_inflight_read() {
    simulate(async |env| {
        // For as long as the close gives them
        let config = FactoryConfig {
            cache_size_mb: 1,
            close_grace: Duration::from_secs(60),
            ..FactoryConfig::default()
        };
        let env = Env {
            databases: Rc::new(Factory::new(env.fs.clone(), config)),
            ..env
        };
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();

        let (first_started, release_first, first) = blocked_read(&lc);
        let (second_started, release_second, second) = blocked_read(&lc);
        first_started.await.unwrap();
        second_started.await.unwrap();
        let closed = Rc::new(Cell::new(false));
        let close = spawn({
            let (lc, closed) = (Rc::clone(&lc), Rc::clone(&closed));
            async move {
                let result = lc.close().await;
                closed.set(true);
                result
            }
        });
        oxia_rt::sleep(Duration::from_secs(1)).await;
        assert!(
            !closed.get(),
            "close returned while two reads were in flight"
        );

        release_first.send(()).unwrap();
        assert_eq!(first.await.unwrap().unwrap(), 2);
        oxia_rt::sleep(Duration::from_secs(1)).await;
        assert!(!closed.get(), "close returned while a read was in flight");

        release_second.send(()).unwrap();
        close.await.unwrap().unwrap();
        assert_eq!(second.await.unwrap().unwrap(), 2);
    })
    .await;
}

/// A read doesn't wait for a write that the log hasn't made durable, and a new term
/// does, whose head covers it.
#[compio::test]
async fn test_leader_controller_read_does_not_wait_for_stalled_append() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        lc.write_and_wait(puts(vec![put("a", "value-a")]))
            .await
            .unwrap();

        let log = lc.log().await;
        let appended = lc.write(puts(vec![put("b", "value-b")])).await;
        assert_eq!(log.last_offset(), 0);
        let response = read_one(&lc, get_value("a")).await;
        assert_eq!(response.value, Some(b"value-a".to_vec()));

        let response = new_term(&lc, 2).await.unwrap();
        assert_eq!(head(&response), (1, 1));
        let _ = appended.unwrap().await;
        lc.close().await.unwrap();
    })
    .await;
}

/// The clients of a shard that changes hear at once that it doesn't lead, and not once the change
/// ends: here a follower of the new leader never truncates its log. Go's wait for the lock.
#[compio::test]
async fn test_leader_controller_clients_do_not_wait_for_a_change() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();
        let session = create_session(&lc, 60_000).await.unwrap();
        new_term(&lc, 2).await.unwrap();
        env.replication_provider.block_truncate.set(true);
        let leading = spawn({
            let lc = Rc::clone(&lc);
            let leadership = become_leader_request(2, 2, &[("f1", 0, 5)]);
            async move { become_leader_with(&lc, &leadership).await }
        });
        env.eventually(async || !env.replication_provider.truncates.borrow().is_empty())
            .await;

        let on_get = async |_: &GetResponse| Ok(());
        for refused in [
            read_all(&lc, vec![get_value("a")]).await.map(drop),
            lc.list_each(&ListRequestView::default(), async |_: &[u8]| Ok(()))
                .await,
            lc.scan_each(&RangeScanRequestView::default(), on_get).await,
            write(&lc, "b").await.map(drop),
            create_session(&lc, 60_000).await.map(drop),
            lc.keep_alive(session).await,
            close_session(&lc, session).await,
        ] {
            let err = refused.unwrap_err();
            let role = Role::Fenced;
            assert!(
                matches!(err, ShardError::NotLeader { role: r } if r == role),
                "{err}"
            );
        }

        lc.close().await.unwrap();
        let err = leading.await.unwrap().unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_rejects_reads_when_not_leader() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();

        let err = read_all(&lc, vec![get_value("a")]).await.unwrap_err();
        assert!(matches!(err, ShardError::NotLeader { .. }), "{err}");
        let request = GetSequenceUpdatesRequestView {
            shard: SHARD,
            key: b"a",
            ..GetSequenceUpdatesRequestView::default()
        };
        let updates = lc.get_sequence_updates(&request, async |_: &[u8]| Ok(()));
        let err = updates.await.unwrap_err();
        assert!(matches!(err, ShardError::NotLeader { .. }), "{err}");
        let err = lc
            .list_each(&ListRequestView::default(), async |_: &[u8]| Ok(()))
            .await
            .unwrap_err();
        assert!(matches!(err, ShardError::NotLeader { .. }), "{err}");
        let err = lc
            .scan_each(&RangeScanRequestView::default(), async |_: &GetResponse| {
                Ok(())
            })
            .await
            .unwrap_err();
        assert!(matches!(err, ShardError::NotLeader { .. }), "{err}");
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_read_stops_on_error() {
    fails_at_each_operation(async |lc| {
        read_all(lc, vec![get_value("k100"), get_value("k150")])
            .await
            .map(drop)
    })
    .await;
    simulate(async |env| {
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();
        write(&lc, "b").await.unwrap();
        let request = ReadRequest {
            shard: Some(SHARD),
            gets: vec![get_value("a"), get_value("b")],
            ..ReadRequest::default()
        };
        let bytes = request.encode_to_vec();
        let view = ReadRequestView::decode_view(&bytes).unwrap();
        let mut keys = 0;
        let err = lc
            .read_each(&view, async |_: &GetResponse| {
                keys += 1;
                Err(ShardError::Cancelled)
            })
            .await
            .unwrap_err();
        assert!(matches!(err, ShardError::Cancelled), "{err}");
        assert_eq!(keys, 1);
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_list_stops_on_error() {
    fails_at_each_operation(async |lc| {
        let request = ListRequestView {
            start_inclusive: b"k100",
            end_exclusive: b"k150",
            ..ListRequestView::default()
        };
        lc.list_each(&request, async |_: &[u8]| Ok(())).await
    })
    .await;
    simulate(async |env| {
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();
        write(&lc, "b").await.unwrap();
        let request = ListRequestView {
            start_inclusive: b"a",
            end_exclusive: b"c",
            ..ListRequestView::default()
        };
        let mut keys = Vec::new();
        let err = lc
            .list_each(&request, async |key: &[u8]| {
                keys.push(key.to_vec());
                Err(ShardError::Cancelled)
            })
            .await
            .unwrap_err();
        assert!(matches!(err, ShardError::Cancelled), "{err}");
        assert_eq!(keys, [b"a"]);
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_range_scan_stops_on_error() {
    fails_at_each_operation(async |lc| {
        let request = RangeScanRequestView {
            start_inclusive: b"k100",
            end_exclusive: b"k150",
            ..RangeScanRequestView::default()
        };
        lc.scan_each(&request, async |_: &GetResponse| Ok(())).await
    })
    .await;
    simulate(async |env| {
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();
        write(&lc, "b").await.unwrap();
        let request = RangeScanRequestView {
            start_inclusive: b"a",
            end_exclusive: b"c",
            ..RangeScanRequestView::default()
        };
        let mut keys = Vec::new();
        let err = lc
            .scan_each(&request, async |record: &GetResponse| {
                keys.push(record.key.clone().unwrap());
                Err(ShardError::Cancelled)
            })
            .await
            .unwrap_err();
        assert!(matches!(err, ShardError::Cancelled), "{err}");
        assert_eq!(keys, [b"a"]);
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_logs_requests_at_debug_level() {
    let logs = capture_logs_at(tracing::Level::DEBUG, async {
        simulate(async |env| {
            let lc = env.open().await;
            new_term_with_features(&lc, 1, &[]).await;
            become_leader(&lc, 1, 1, &[]).await.unwrap();
            let (subscription, batches) = env.subscribe(&lc, Some(INVALID_OFFSET));
            write(&lc, "a").await.unwrap();
            env.eventually(async || batches.borrow().len() > 1).await;
            read_all(&lc, vec![get_value("a")]).await.unwrap();
            list(&lc, "", "z", false).await;
            range_scan(&lc, "", "z", false).await;
            drop(subscription);
            lc.close().await.unwrap();
        })
        .await;
    })
    .await;
    for message in [
        "Appending proposal to WAL",
        "Got a new list of notification batches",
        "Received read request",
        "Received list request",
        "Received range-scan request",
    ] {
        assert!(
            logs.iter().any(|line| line.contains(message)),
            "{message}: {logs:#?}"
        );
    }
}

async fn fails_at_each_operation(read: impl AsyncFn(&Lc) -> Result<(), ShardError>) {
    let mut failed = 0;
    for n in 1.. {
        let reached = simulate(async |env| {
            let lc = env.cold_leader().await;
            let ops = env.fs.ops();
            env.fs.fail_at(n);
            let result = read(&lc).await;
            env.fs.stop_failing();
            let reached = env.fs.ops() - ops >= n;
            if reached {
                let err = result.unwrap_err();
                assert!(matches!(err, ShardError::DatabaseFailed(_)), "{n}: {err}");
                failed += 1;
            } else {
                result.unwrap();
            }
            lc.close().await.unwrap();
            reached
        })
        .await;
        if !reached {
            break;
        }
    }
    assert!(failed > 0);
}

type BlockedRead = (
    oneshot::Receiver<()>,
    oneshot::Sender<()>,
    JoinHandle<Result<usize, ShardError>>,
);

fn blocked_read(lc: &Rc<Lc>) -> BlockedRead {
    let (started, read_started) = oneshot::channel();
    let (release, released) = oneshot::channel::<()>();
    let read = spawn({
        let lc = Rc::clone(lc);
        async move {
            let request = ReadRequest {
                shard: Some(SHARD),
                gets: vec![get_value("a"), get_value("a")],
                ..ReadRequest::default()
            };
            let bytes = request.encode_to_vec();
            let view = ReadRequestView::decode_view(&bytes).unwrap();
            let (mut started, mut released) = (Some(started), Some(released));
            let mut count = 0;
            lc.read_each(&view, async |_: &GetResponse| {
                count += 1;
                if let Some(started) = started.take() {
                    started.send(()).unwrap();
                    released.take().unwrap().await.unwrap();
                }
                Ok(())
            })
            .await
            .map(|()| count)
        }
    });
    (read_started, release, read)
}
