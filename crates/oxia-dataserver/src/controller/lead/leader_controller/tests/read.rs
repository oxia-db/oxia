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
use oxia_runtime::allocation::allocated_bytes;
use std::pin::{Pin, pin};
use std::task::Poll;
use std::time::Duration;

use crate::db::tests::{get_value, poll_now, put, puts};

use super::fixtures::{Env, Lc, SHARD, simulate};
use super::requests::{
    become_leader, capture_logs_at, head, list, new_term, new_term_with_features, range_scan,
    range_scan_with, read_all, read_one, scanned_keys, write,
};
use crate::controller::lead::leader_controller::error::LeaderError;
use crate::db::DbError;
use crate::db::kvstore::GetBuf;
use crate::wal::INVALID_OFFSET;
use buffa::MessageView;
use oxia_proto::io::oxia::proto::v1::{ListRequestView, RangeScanRequestView, ReadRequestView};
use oxia_proto::replication::ServingStatus;
use oxia_runtime::JoinHandle;
use std::cell::Cell;
use std::rc::Rc;
use tokio::sync::oneshot;

/// A read allocates as many bytes as the same gets of the database into one
/// working space and one response (D39), whose buffers the first get grows and
/// the ones after it reuse. Not in the Go tests.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_leader_controller_read_allocations() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let value = "v".repeat(1024);
        let keys = ["/a", "/b", "/c", "/d"];
        lc.write(puts(keys.map(|key| put(key, &value)).into()))
            .await
            .unwrap();
        let gets = Vec::from(keys.map(get_value));
        assert_eq!(read_all(&lc, gets.clone()).await.unwrap().len(), 4);
        let request = ReadRequest {
            shard: Some(SHARD),
            gets,
            ..ReadRequest::default()
        };
        let bytes = request.encode_to_vec();
        let view = ReadRequestView::decode_view(&bytes).unwrap();

        let mut found = 0;
        let (read_n, read) = allocated_bytes(|| {
            poll_now(lc.read(&view, async |response: &GetResponse| {
                assert_eq!(response.value.as_deref(), Some(value.as_bytes()));
                found += 1;
                Ok(())
            }))
        });
        assert!(matches!(read, Poll::Ready(Ok(()))));
        assert_eq!(found, 4);
        let db = lc.db().unwrap();
        let (db_n, ()) = allocated_bytes(|| {
            let (mut buf, mut response) = (GetBuf::new(), GetResponse::default());
            for get in view.gets.iter() {
                let got = poll_now(db.get(get, &mut buf, &mut response));
                assert!(matches!(got, Poll::Ready(Ok(()))));
            }
        });
        assert_eq!(read_n, db_n);
        drop(db);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_list() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let keys = ["/a", "/b", "/c", "/d"];
        lc.write(puts(keys.iter().map(|key| put(*key, "0")).collect()))
            .await
            .unwrap();

        assert_eq!(list(&lc, "/a", "/c", false).await, ["/a", "/b"]);
        assert!(list(&lc, "/y", "/z", false).await.is_empty());
        assert_eq!(list(&lc, "/a", "/c", true).await, ["/a", "/b", "/c"]);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_range_scan() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let keys = ["/a", "/b", "/c", "/d"];
        lc.write(puts(keys.iter().map(|key| put(*key, "0")).collect()))
            .await
            .unwrap();

        let results = scanned_keys(range_scan(&lc, "/a", "/c", false).await);
        assert_eq!(results, ["/a", "/b"]);
        assert!(range_scan(&lc, "/y", "/z", false).await.is_empty());
        let results = scanned_keys(range_scan(&lc, "/a", "/c", true).await);
        assert_eq!(results, ["/a", "/b", "/c"]);
        lc.close().await.unwrap();
    });
}

/// A scan of the keys allocates as many bytes as the same scan of the database
/// into one response (D39), whose buffers the first record grows and the ones
/// after it reuse. Not in the Go tests.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_leader_controller_range_scan_allocations() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let value = "v".repeat(1024);
        let keys = ["/a", "/b", "/c", "/d"];
        lc.write(puts(keys.map(|key| put(key, &value)).into()))
            .await
            .unwrap();
        let request = RangeScanRequestView {
            start_inclusive: b"/a",
            end_exclusive: b"/e",
            ..RangeScanRequestView::default()
        };
        assert_eq!(range_scan_with(&lc, &request).await.len(), 4);

        let mut scanned = 0;
        let (scan_n, scan) = allocated_bytes(|| {
            poll_now(lc.range_scan(&request, async |record: &GetResponse| {
                assert_eq!(record.value.as_deref(), Some(value.as_bytes()));
                scanned += 1;
                Ok(())
            }))
        });
        assert!(matches!(scan, Poll::Ready(Ok(()))));
        assert_eq!(scanned, 4);
        let db = lc.db().unwrap();
        let (db_n, scan) = allocated_bytes(|| {
            poll_now(async {
                let mut it = db.range_scan(&request).await?;
                let mut record = GetResponse::default();
                while it.is_valid() {
                    it.record(&mut record)?;
                    it.next().await?;
                }
                Ok::<_, DbError>(())
            })
        });
        assert!(matches!(scan, Poll::Ready(Ok(()))));
        assert_eq!(scan_n, db_n);
        drop(db);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_close_waits_for_inflight_read() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();

        let (first_started, release_first, first) = blocked_read(&env, &lc);
        let (second_started, release_second, second) = blocked_read(&env, &lc);
        first_started.await.unwrap();
        second_started.await.unwrap();
        let closed = Rc::new(Cell::new(false));
        let close = env.runtime.spawn({
            let (lc, closed) = (Rc::clone(&lc), Rc::clone(&closed));
            async move {
                let result = lc.close().await;
                closed.set(true);
                result
            }
        });
        env.runtime.sleep(Duration::from_secs(1)).await;
        assert!(
            !closed.get(),
            "close returned while two reads were in flight"
        );

        release_first.send(()).unwrap();
        assert_eq!(first.await.unwrap(), 2);
        env.runtime.sleep(Duration::from_secs(1)).await;
        assert!(!closed.get(), "close returned while a read was in flight");

        release_second.send(()).unwrap();
        close.await.unwrap();
        assert_eq!(second.await.unwrap(), 2);
    });
}

#[test]
fn test_leader_controller_read_does_not_wait_for_stalled_append() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        lc.write(puts(vec![put("a", "value-a")])).await.unwrap();

        let turn = lc.proposing.lock().await;
        let stalled = env.runtime.spawn({
            let lc = Rc::clone(&lc);
            async move { lc.write(puts(vec![put("b", "value-b")])).await }
        });
        env.runtime.sleep(Duration::from_millis(100)).await;
        let response = read_one(&lc, get_value("a")).await;
        assert_eq!(response.value, Some(b"value-a".to_vec()));

        let returned = Rc::new(Cell::new(false));
        let new_term = env.runtime.spawn({
            let (lc, returned) = (Rc::clone(&lc), Rc::clone(&returned));
            async move {
                let response = new_term(&lc, 2).await;
                returned.set(true);
                response
            }
        });
        env.runtime.sleep(Duration::from_secs(1)).await;
        assert!(!returned.get());

        drop(turn);
        let response = new_term.await.unwrap();
        assert_eq!(head(&response), (1, 1));
        let _ = stalled.await;
        lc.close().await.unwrap();
    });
}

/// A read, a list and a range scan that come while the shard takes a new term
/// wait for it, then fail, as the shard no longer leads: Go's `NewTerm` holds
/// the lock under which they check the status. Not in the Go tests.
#[test]
fn test_leader_controller_reads_wait_for_a_new_term() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();

        // The new term stores itself, then waits for the tasks of the term it
        // ends, before it fences the shard: it stays there until polled again
        let mut taking = pin!(new_term(&lc, 2));
        assert!(poll_now(taking.as_mut()).is_pending());
        assert_eq!(lc.db().unwrap().read_term().await.unwrap().0, 2);
        assert_eq!(lc.status(), ServingStatus::LEADER);

        let ended = Rc::new(Cell::new(0));
        let spawn = |read: Pin<Box<dyn Future<Output = Result<(), LeaderError>>>>| {
            let ended = Rc::clone(&ended);
            env.runtime.spawn(async move {
                let result = read.await;
                ended.set(ended.get() + 1);
                result
            })
        };
        let reads = [
            spawn(Box::pin({
                let lc = Rc::clone(&lc);
                async move { read_all(&lc, vec![get_value("a")]).await.map(drop) }
            })),
            spawn(Box::pin({
                let lc = Rc::clone(&lc);
                async move {
                    let request = ListRequestView::default();
                    lc.list(&request, async |_: &[u8]| Ok(())).await
                }
            })),
            spawn(Box::pin({
                let lc = Rc::clone(&lc);
                async move {
                    let request = RangeScanRequestView::default();
                    let on_next = async |_: &GetResponse| Ok(());
                    lc.range_scan(&request, on_next).await
                }
            })),
        ];
        env.runtime.sleep(Duration::from_secs(1)).await;
        assert_eq!(ended.get(), 0, "served during the new term");

        taking.await.unwrap();
        for read in reads {
            let result = read.await;
            assert!(matches!(result, Err(LeaderError::NotLeader)), "{result:?}");
        }
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_rejects_reads_when_not_leader() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();

        let err = read_all(&lc, vec![get_value("a")]).await.unwrap_err();
        assert!(matches!(err, LeaderError::NotLeader), "{err}");
        let request = GetSequenceUpdatesRequestView {
            shard: SHARD,
            key: b"a",
            ..GetSequenceUpdatesRequestView::default()
        };
        let err = lc.get_sequence_updates(&request).await.unwrap_err();
        assert!(matches!(err, LeaderError::NotLeader), "{err}");
        let err = lc
            .list(&ListRequestView::default(), async |_: &[u8]| Ok(()))
            .await
            .unwrap_err();
        assert!(matches!(err, LeaderError::NotLeader), "{err}");
        let err = lc
            .range_scan(&RangeScanRequestView::default(), async |_: &GetResponse| {
                Ok(())
            })
            .await
            .unwrap_err();
        assert!(matches!(err, LeaderError::NotLeader), "{err}");
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_read_stops_on_error() {
    fails_at_each_operation(async |lc| {
        read_all(lc, vec![get_value("k100"), get_value("k150")])
            .await
            .map(drop)
    });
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
            .read(&view, async |_: &GetResponse| {
                keys += 1;
                Err(LeaderError::Cancelled)
            })
            .await
            .unwrap_err();
        assert!(matches!(err, LeaderError::Cancelled), "{err}");
        assert_eq!(keys, 1);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_list_stops_on_error() {
    fails_at_each_operation(async |lc| {
        let request = ListRequestView {
            start_inclusive: b"k100",
            end_exclusive: b"k150",
            ..ListRequestView::default()
        };
        lc.list(&request, async |_: &[u8]| Ok(())).await
    });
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
            .list(&request, async |key: &[u8]| {
                keys.push(key.to_vec());
                Err(LeaderError::Cancelled)
            })
            .await
            .unwrap_err();
        assert!(matches!(err, LeaderError::Cancelled), "{err}");
        assert_eq!(keys, [b"a"]);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_range_scan_stops_on_error() {
    fails_at_each_operation(async |lc| {
        let request = RangeScanRequestView {
            start_inclusive: b"k100",
            end_exclusive: b"k150",
            ..RangeScanRequestView::default()
        };
        lc.range_scan(&request, async |_: &GetResponse| Ok(()))
            .await
    });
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
            .range_scan(&request, async |record: &GetResponse| {
                keys.push(record.key.clone().unwrap());
                Err(LeaderError::Cancelled)
            })
            .await
            .unwrap_err();
        assert!(matches!(err, LeaderError::Cancelled), "{err}");
        assert_eq!(keys, [b"a"]);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_logs_requests_at_debug_level() {
    let logs = capture_logs_at(tracing::Level::DEBUG, || {
        simulate(async |env| {
            let lc = env.open().await;
            new_term_with_features(&lc, 1, &[]).await;
            become_leader(&lc, 1, 1, &[]).await.unwrap();
            let (subscription, batches) = env.subscribe(&lc, Some(INVALID_OFFSET));
            write(&lc, "a").await.unwrap();
            env.eventually(|| batches.borrow().len() > 1).await;
            read_all(&lc, vec![get_value("a")]).await.unwrap();
            list(&lc, "", "z", false).await;
            range_scan(&lc, "", "z", false).await;
            drop(subscription);
            lc.close().await.unwrap();
        });
    });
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

fn fails_at_each_operation(read: impl AsyncFn(&Lc) -> Result<(), LeaderError>) {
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
                assert!(matches!(err, LeaderError::Db(_)), "{n}: {err}");
                failed += 1;
            } else {
                result.unwrap();
            }
            lc.close().await.unwrap();
            reached
        });
        if !reached {
            break;
        }
    }
    assert!(failed > 0);
}

type BlockedRead = (
    oneshot::Receiver<()>,
    oneshot::Sender<()>,
    JoinHandle<Result<usize, LeaderError>>,
);

fn blocked_read(env: &Env, lc: &Rc<Lc>) -> BlockedRead {
    let (started, read_started) = oneshot::channel();
    let (release, released) = oneshot::channel::<()>();
    let read = env.runtime.spawn({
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
            lc.read(&view, async |_: &GetResponse| {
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
