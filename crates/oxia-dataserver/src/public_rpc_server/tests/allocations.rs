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
    GetResponse, RangeScanRequest, RangeScanRequestView, ReadRequest, ReadRequestView,
};
use oxia_runtime::allocation::allocated_bytes;

use super::fixtures::{Calls, finish, lead, message};
use crate::controller::shards_director::tests::{Sd, simulate};
use crate::db::tests::{get_value, poll_now, put, puts};
use crate::public_rpc_server::reads::MAX_TOTAL_SCAN_BATCH_COUNT;
use crate::public_rpc_server::serve;
use crate::router::shards::Shard;

/// A Read allocates only the buffers of its messages: that of a message of
/// one get at once, and each one after the first with the room of the first.
#[test]
fn test_public_rpc_server_read_allocations() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let leader = led.leader().unwrap();
        let calls = Calls::new();
        // Three fill a message, but not its buffer, which has room for four
        let value = vec![b'v'; 700 * 1024];
        let request = puts(vec![put("a", &value)]);
        calls.call(&led, "Write", &request).await;

        // What a Read of `gets` gets allocates past the leader's own, and its
        // messages
        let read = |gets: usize| {
            let request = message(&ReadRequest {
                gets: vec![get_value("a"); gets],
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
        read(9);
        let (none_n, messages) = read(0);
        assert!(messages.is_empty());
        let (one_n, messages) = read(1);
        let len = messages[0].len();
        let (buffer_n, _) = allocated_bytes(|| black_box(Vec::<u8>::with_capacity(len)));
        assert_eq!(one_n - none_n, buffer_n);

        let (two_n, messages) = read(6);
        assert_eq!(messages.len(), 2);
        let (three_n, messages) = read(9);
        assert_eq!(messages.len(), 3);
        assert_eq!(three_n - two_n, buffer_like_first(messages));
        drop(leader);
        Shard::close(led).await;
    });
}

/// A RangeScan allocates only the buffers of its messages, each one after the
/// first with the room of the first.
#[test]
fn test_public_rpc_server_range_scan_allocations() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let leader = led.leader().unwrap();
        let calls = Calls::new();
        let key = |i: usize| format!("a-{i:04}");
        let records = (0..3 * MAX_TOTAL_SCAN_BATCH_COUNT).map(|i| put(key(i), "v"));
        calls.call(&led, "Write", &puts(records.collect())).await;

        // What a RangeScan of `count` messages allocates past the leader's own,
        // and the messages
        let scan = |count: usize| {
            let request = message(&RangeScanRequest {
                start_inclusive: key(0).into(),
                end_exclusive: key(count * MAX_TOTAL_SCAN_BATCH_COUNT).into(),
                ..RangeScanRequest::default()
            });
            let (leader_n, scan) = allocated_bytes(|| {
                let request = RangeScanRequestView::decode_view(&request).unwrap();
                poll_now(leader.range_scan(&request, async |_: &GetResponse| Ok(())))
            });
            assert!(matches!(scan, Poll::Ready(Ok(()))));
            let (n, messages) = serve_now(&calls, &led, "RangeScan", request);
            assert_eq!(messages.len(), count);
            (n - leader_n, messages)
        };
        scan(3);
        let (two_n, _) = scan(2);
        let (three_n, messages) = scan(3);
        assert_eq!(three_n - two_n, buffer_like_first(messages));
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

/// What a message allocates if that is only its buffer, with the room that
/// the first of `messages` has in its own.
fn buffer_like_first(mut messages: Vec<Bytes>) -> u64 {
    let room = Vec::from(messages.swap_remove(0)).capacity();
    allocated_bytes(|| black_box(Bytes::from(Vec::with_capacity(room)))).0
}
