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

#![cfg_attr(target_env = "msvc", allow(dead_code, unused_imports))]

use crate::controller::lead::secondary_indexes::list::secondary_index_list;
use crate::controller::lead::secondary_indexes::range_scan::secondary_index_range_scan;
use crate::controller::lead::secondary_indexes::write::WrapperUpdateCallback;
use crate::db::DbError;
use oxia_proto::io::oxia::proto::v1::GetResponse;
use oxia_proto::io::oxia::proto::v1::KeyComparisonType;
use oxia_proto::io::oxia::proto::v1::ListRequestView;
use oxia_proto::io::oxia::proto::v1::RangeScanRequestView;

use std::task::Poll;

use buffa::{Message, MessageView};
use oxia_common::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::PutRequest;
#[cfg(not(target_env = "msvc"))]
use oxia_runtime::allocation::allocated_bytes;
use roble::sim::SimFs;

use super::*;
use crate::db::Db;
use crate::db::tests::{Stores, index, poll_now, put, puts, simulate, write_with};

/// A list or a range scan through an index fails when a read of the disk
/// fails: as it starts, or as it moves, which reads the next entries and, for
/// a range scan, their records. It is then on no entry. A get through an index
/// fails as its reads do too: a FLOOR that fails its seek doesn't go on to the
/// entry before, which Go's did once, nor does a LOWER that fails to read the
/// entries of a shorter key answer with the entry before the search key. Go
/// fails the making of the iterator and the reads of the records with a hook
/// on the database; making a prefix iterator reads nothing here, as for
/// TestDBKeyPrefixIteratorFailsWhenScanFails. The secondary keys and the
/// values are long, so that each entry and each record takes reads of its
/// own. The entries of the index "a" sort first, and fill the block that the
/// open of the database reads after its features: the list reads its first
/// entry from the disk too.
#[test]
fn test_secondary_index_reads_fail_on_read_error() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        let long = "x".repeat(100_000);
        let records = (0..3).map(|i| PutRequest {
            secondary_indexes: vec![
                index("a", &format!("a{i}{long}")),
                index("idx", &format!("s{i}{long}")),
            ],
            ..put(format!("/{i}"), &long)
        });
        let mut callback = WrapperUpdateCallback::default();
        write_with(&db, &puts(records.collect()), 0, 0, &mut callback)
            .await
            .unwrap();
        // The entries and the records go to the disk
        db.close().await.unwrap();

        let list = list_request(Some("idx"), "s", "t", false);
        let list_failures =
            read_failures(&stores, async |db| try_list_index(db, &list).await).await;
        let scan = scan_request(Some("idx"), "s", "t", false);
        let scan_failures =
            read_failures(&stores, async |db| try_scan_index(db, &scan).await).await;
        for at in [FailedAt::Start, FailedAt::Move] {
            // A range scan also fails on the reads of the records
            let listed = failed_at(&list_failures, at);
            let scanned = failed_at(&scan_failures, at);
            let context = format!("{at:?}: {list_failures:?} {scan_failures:?}");
            assert!(0 < listed && listed < scanned, "{context}");
        }
        for (comparison, key) in [
            (KeyComparisonType::EQUAL, format!("s1{long}")),
            (KeyComparisonType::FLOOR, format!("s1{long}")),
            // The walk back from the search key finds the entry of "/0", and
            // then LOWER reads the entries of the secondary key of "/1", which
            // the requested key extends
            (KeyComparisonType::LOWER, format!("s1{long}\x01")),
        ] {
            let get = get_request("idx", key, comparison);
            let get_failures = read_failures(&stores, async |db| {
                let response = get_index(db, &get).await;
                response.map_err(|err| (FailedAt::Start, err))
            })
            .await;
            assert!(!get_failures.is_empty(), "{comparison:?}");
        }
    });
}

/// Once its buffers have grown, a list through an index allocates nothing of
/// its own as it moves (D39), over a range with an inclusive end too, which
/// seeks to the entries of its end key and skips those of the keys that
/// extend it: as many bytes as the same moves of its prefix iterator. A range
/// scan allocates as it moves what the list does and the read of the record
/// of the entry does. Not in the Go tests.
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_secondary_index_reads_allocations() {
    simulate(async |stores| {
        let db = stores.open(Encoder::Natural).await;
        // In the order of their entries. The first is the longest, so that its
        // keys grow the buffers
        let records = [
            ("/aaaaaaaa", "aaaaaaaa"),
            // Between the end bound of "b" and the entries of "b"
            ("/b", "b\x00"),
            ("/c", "b"),
            // Extends "b" with the separator
            ("/d", "b\x01x"),
        ];
        let write = records.map(|(key, secondary_key)| PutRequest {
            secondary_indexes: vec![index("idx", secondary_key)],
            ..put(key, "v")
        });
        let mut callback = WrapperUpdateCallback::default();
        write_with(&db, &puts(write.into()), 0, 0, &mut callback)
            .await
            .unwrap();

        // To the entry of "/c", seeking past the one of "/b", then past the
        // end, skipping the one of "/d"
        let bytes = list_request(Some("idx"), "a", "b", true).encode_to_vec();
        let view = ListRequestView::decode_view(&bytes).unwrap();
        let mut it = secondary_index_list(&db, &view).await.unwrap();
        assert_eq!(it.key(), b"/aaaaaaaa");
        let (to_c, moved) = allocated_bytes(|| poll_now(it.next()));
        assert!(matches!(moved, Poll::Ready(Ok(true))));
        assert_eq!(it.key(), b"/c");
        let (past_end, moved) = allocated_bytes(|| poll_now(it.next()));
        assert!(matches!(moved, Poll::Ready(Ok(false))));
        drop(it);

        // The same moves of its prefix iterator
        let prefix = b"__oxia/idx/idx/";
        let mut raw = db
            .key_prefix_iterator(prefix, b"__oxia/idx/idx/b\x02")
            .unwrap();
        let start = poll_now(raw.seek_ge(b"__oxia/idx/idx/a"));
        assert!(matches!(start, Poll::Ready(Ok(true))));
        let (raw_to_c, moved) = allocated_bytes(|| {
            let _ = poll_now(raw.next());
            poll_now(raw.seek_ge(b"__oxia/idx/idx/b\x01"))
        });
        assert!(matches!(moved, Poll::Ready(Ok(true))));
        assert_eq!(raw.key(), b"__oxia/idx/idx/b\x01%2Fc");
        let (raw_past_end, moved) = allocated_bytes(|| {
            let _ = poll_now(raw.next());
            poll_now(raw.next())
        });
        assert!(matches!(moved, Poll::Ready(Ok(false))));
        assert_eq!((to_c, past_end), (raw_to_c, raw_past_end));
        drop(raw);

        let bytes = scan_request(Some("idx"), "a", "c", false).encode_to_vec();
        let view = RangeScanRequestView::decode_view(&bytes).unwrap();
        let mut scan = secondary_index_range_scan(&db, &view).await.unwrap();
        let bytes = list_request(Some("idx"), "a", "c", false).encode_to_vec();
        let view = ListRequestView::decode_view(&bytes).unwrap();
        let mut list = secondary_index_list(&db, &view).await.unwrap();
        let mut reader = db.key_prefix_iterator(b"", b"").unwrap();
        let mut response = GetResponse::default();
        // The first record grows the buffers of the response
        let read = poll_now(reader.record(b"/aaaaaaaa", b"aaaaaaaa", true, &mut response));
        assert!(matches!(read, Poll::Ready(Ok(()))));
        for (key, secondary_key) in &records[1..] {
            let (scan_n, moved) = allocated_bytes(|| poll_now(scan.next()));
            assert!(matches!(moved, Poll::Ready(Ok(true))), "{key}");
            let (list_n, moved) = allocated_bytes(|| poll_now(list.next()));
            assert!(matches!(moved, Poll::Ready(Ok(true))), "{key}");
            let (record_n, read) = allocated_bytes(|| {
                let (key, secondary_key) = (key.as_bytes(), secondary_key.as_bytes());
                poll_now(reader.record(key, secondary_key, true, &mut response))
            });
            assert!(matches!(read, Poll::Ready(Ok(()))), "{key}");
            assert_eq!(scan.record(), &response, "{key}");
            assert_eq!(scan_n, list_n + record_n, "{key}");
        }
        drop((scan, list, reader));
        db.close().await.unwrap();
    });
}

/// Runs `read` again and again on the database of shard 1, opened with empty
/// caches, with the n-th operation of the filesystem failing, from the first,
/// until a run doesn't reach it. A run either returns what a run without
/// failures returns, or fails with the simulated failure. Returns where each
/// failed run failed.
async fn read_failures<T: PartialEq + std::fmt::Debug>(
    stores: &Stores,
    mut read: impl AsyncFnMut(&Db<SimFs>) -> Result<T, (FailedAt, DbError)>,
) -> Vec<FailedAt> {
    let db = open_cold(stores).await;
    let expected = read(&db).await.unwrap();
    db.close().await.unwrap();
    let mut failures = Vec::new();
    for n in 1.. {
        let db = open_cold(stores).await;
        let ops = stores.fs.ops();
        stores.fs.fail_at(n);
        let result = read(&db).await;
        stores.fs.stop_failing();
        let reached = stores.fs.ops() - ops >= n;
        match result {
            Ok(read) => assert_eq!(read, expected, "{n}"),
            Err((at, err)) => {
                assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
                failures.push(at);
            }
        }
        db.close().await.unwrap();
        if !reached {
            break;
        }
    }
    failures
}
