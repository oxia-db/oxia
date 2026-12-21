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

//! What the calls of the public port allocate for their responses (D39). Not
//! in the Go tests.

use std::hint::black_box;
use std::rc::Rc;
use std::task::Poll;

use buffa::MessageView;
use bytes::Bytes;
use oxia_common::rpc::grpc::Code;
use oxia_proto::io::oxia::proto::v1::{
    GetResponse, ListRequest, ListRequestView, RangeScanRequest, RangeScanRequestView, ReadRequest,
    ReadRequestView,
};
use oxia_runtime::allocation::allocated_bytes;

use super::fixtures::{Calls, finish, lead, message};
use crate::controller::shards_director::tests::{Sd, simulate};
use crate::db::tests::{get_value, poll_now, put, puts};
use crate::public_rpc_server::reads::{
    MAX_TOTAL_LIST_KEY_SIZE, MAX_TOTAL_READ_VALUE_SIZE, MAX_TOTAL_SCAN_BATCH_COUNT,
};
use crate::public_rpc_server::serve;
use crate::router::shards::Shard;

/// A Read allocates only the buffers of its messages, each of them once but
/// the first, which grows as the gets come, and none for a next message that
/// doesn't come.
#[test]
fn test_public_rpc_server_read_allocations() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let leader = led.leader().unwrap();
        let calls = Calls::new();
        // Three fill a message
        let value = vec![b'v'; 700 * 1024];
        let full = vec![b'v'; MAX_TOTAL_READ_VALUE_SIZE];
        let request = puts(vec![put("a", &value), put("full", &full)]);
        calls.call(&led, "Write", &request).await;

        // What a Read of `gets` gets of `key` allocates past the leader's own,
        // and its messages
        let read = |key: &str, gets: usize| {
            let request = message(&ReadRequest {
                gets: vec![get_value(key); gets],
                ..ReadRequest::default()
            });
            let (leader_n, read) = allocated_bytes(|| {
                let request = ReadRequestView::decode_view(&request).unwrap();
                poll_now(leader.read(&request, async |_: &GetResponse| Ok(())))
            });
            assert!(matches!(read, Poll::Ready(Ok(()))));
            let (n, messages) = serve_now(&calls, &led, "Read", request);
            (n - leader_n, messages)
        };
        read("a", 6);
        let (none_n, messages) = read("a", 0);
        assert!(messages.is_empty());
        for key in ["a", "full"] {
            let (one_n, messages) = read(key, 1);
            assert_eq!(one_n - none_n, buffer_of_last(messages), "{key}");
        }

        let (one_n, _) = read("a", 3);
        let (two_n, messages) = read("a", 6);
        assert_eq!(messages.len(), 2);
        assert_eq!(two_n - one_n, buffer_of_last(messages));
        drop(leader);
        Shard::close(led).await;
    });
}

/// A List allocates only the buffers of its messages, each of them once but
/// the first, which grows as the keys come, and none for a next message that
/// doesn't come.
#[test]
fn test_public_rpc_server_list_allocations() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let leader = led.leader().unwrap();
        let calls = Calls::new();
        // Each key counts for 1.5 KiB, with the 2 bytes of its length. With
        // 1 KiB, the doubling of the first buffer would end at the length of a
        // full message, and `Bytes` takes a full `Vec` without allocating
        let full = MAX_TOTAL_LIST_KEY_SIZE.div_ceil(1536);
        let key = |i: usize| format!("a-{i:01532}");
        let records = (0..3 * full).map(|i| put(key(i), "v"));
        calls.call(&led, "Write", &puts(records.collect())).await;

        // What a List of `count` keys allocates past the leader's own, and its
        // messages
        let list = |count: usize| {
            let request = message(&ListRequest {
                start_inclusive: key(0).into(),
                end_exclusive: key(count).into(),
                ..ListRequest::default()
            });
            let (leader_n, list) = allocated_bytes(|| {
                let request = ListRequestView::decode_view(&request).unwrap();
                poll_now(leader.list(&request, async |_: &[u8]| Ok(())))
            });
            assert!(matches!(list, Poll::Ready(Ok(()))));
            let (n, messages) = serve_now(&calls, &led, "List", request);
            (n - leader_n, messages)
        };
        list(3 * full);
        let (mut last_n, _) = list(full);
        // As much as a message that isn't full: no buffer for a next one
        assert_eq!(last_n, list(full - 1).0);
        for count in [2, 3] {
            let (n, messages) = list(count * full);
            assert_eq!(messages.len(), count);
            assert_eq!(n - last_n, buffer_of_last(messages), "{count}");
            last_n = n;
        }
        drop(leader);
        Shard::close(led).await;
    });
}

/// A RangeScan allocates only the buffers of its messages, each of them once
/// but the first, which grows as the records come, and none for a next message
/// that doesn't come.
#[test]
fn test_public_rpc_server_range_scan_allocations() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let leader = led.leader().unwrap();
        let calls = Calls::new();
        let key = |i: usize| format!("a-{i:04}");
        let records = (0..3 * MAX_TOTAL_SCAN_BATCH_COUNT).map(|i| put(key(i), "v"));
        calls.call(&led, "Write", &puts(records.collect())).await;

        // What a RangeScan of `count` records allocates past the leader's own,
        // and its messages
        let scan = |count: usize| {
            let request = message(&RangeScanRequest {
                start_inclusive: key(0).into(),
                end_exclusive: key(count).into(),
                ..RangeScanRequest::default()
            });
            let (leader_n, scan) = allocated_bytes(|| {
                let request = RangeScanRequestView::decode_view(&request).unwrap();
                poll_now(leader.range_scan(&request, async |_: &GetResponse| Ok(())))
            });
            assert!(matches!(scan, Poll::Ready(Ok(()))));
            let (n, messages) = serve_now(&calls, &led, "RangeScan", request);
            (n - leader_n, messages)
        };
        let full = MAX_TOTAL_SCAN_BATCH_COUNT;
        scan(3 * full);
        let (mut last_n, _) = scan(full);
        // As much as a message that isn't full: no buffer for a next one
        assert_eq!(last_n, scan(full - 1).0);
        // The second is a little longer than the first: its version ids are
        for count in [2, 3] {
            let (n, messages) = scan(count * full);
            assert_eq!(messages.len(), count);
            assert_eq!(n - last_n, buffer_of_last(messages), "{count}");
            last_n = n;
        }
        drop(leader);
        Shard::close(led).await;
    });
}

/// Serves a call of `method` with `request`, whose client takes its messages
/// once it has ended: what that allocates, and the messages.
fn serve_now(calls: &Calls, led: &Rc<Sd>, method: &str, request: Bytes) -> (u64, Vec<Bytes>) {
    let (caller, end) = calls.open(led, method, Some(request));
    // Credit for all of them
    caller.grant(1 << 30);
    let (n, served) = allocated_bytes(|| poll_now(serve(led, end)));
    assert_eq!(served, Poll::Ready(()));
    let Poll::Ready((messages, status)) = poll_now(finish(&caller)) else {
        panic!("the call has ended");
    };
    assert_eq!(status.code(), Code::Ok, "{}", status.message());
    (n, messages)
}

/// What the last of `messages` allocates if it takes its buffer at once, with
/// little more room than it needs.
fn buffer_of_last(mut messages: Vec<Bytes>) -> u64 {
    let message = Vec::from(messages.pop().unwrap());
    let (len, room) = (message.len(), message.capacity());
    assert!(room <= len + len / 4, "{room} for {len}");
    let buffer = || {
        let mut buffer = Vec::with_capacity(room);
        buffer.extend_from_slice(&message);
        black_box(Bytes::from(buffer))
    };
    allocated_bytes(buffer).0
}
