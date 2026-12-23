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

use std::future::{Future, poll_fn};
use std::pin::pin;
use std::task::Poll;

use oxia_config::DEFAULT_NAMESPACE;
use oxia_dsapi::headers::METADATA_SPLIT_HASH_RANGE_MIN;
use oxia_error::{Code, Status};
use oxia_proto::replication::{EntryId, SnapshotChunk, SnapshotResponse, TruncateRequest};

use super::fixtures::*;
use crate::rpc::rpc_provider::rpc_provider::*;

#[test]
fn test_fake_replication_rpc_get_replicate_stream_acks_each_entry() {
    run(|_| async {
        let rpc = FakeReplicationRpc::default();
        let metadata = [(METADATA_SPLIT_HASH_RANGE_MIN, "5".to_owned())];
        let stream = rpc
            .get_replicate_stream(FOLLOWER, DEFAULT_NAMESPACE, 3, 4, &metadata)
            .await
            .unwrap();
        assert_eq!(rpc.open.get(), 1);
        let opened = rpc.streams.borrow()[0].clone();
        assert_eq!(opened.follower, FOLLOWER);
        assert_eq!(opened.namespace, DEFAULT_NAMESPACE);
        assert_eq!((opened.shard, opened.term), (3, 4));
        assert_eq!(opened.metadata, metadata);
        stream.send(&append(7)).await.unwrap();
        stream.send(&append(8)).await.unwrap();
        assert_eq!(stream.recv().await.unwrap().unwrap().offset, 7);
        assert_eq!(stream.recv().await.unwrap().unwrap().offset, 8);
        assert_eq!(rpc.sent(FOLLOWER), [7, 8]);
        assert_eq!(rpc.append(FOLLOWER, 1).await.commit_offset, 7);
        drop(stream);
        assert_eq!(rpc.open.get(), 0);
    });
}

#[test]
fn test_fake_replication_rpc_get_replicate_stream_fails_from_the_hook() {
    run(|_| async {
        let rpc = FakeReplicationRpc::default();
        *rpc.get_replicate_stream.borrow_mut() =
            Box::new(|_| Err(Status::new(Code::Unavailable, "down")));
        let stream = rpc.get_replicate_stream(FOLLOWER, DEFAULT_NAMESPACE, 1, 1, &[]);
        assert_eq!(stream.await.err().unwrap().code(), Code::Unavailable);
        assert_eq!(rpc.streams.borrow().len(), 1);
        assert_eq!(rpc.open.get(), 0);
    });
}

#[test]
fn test_fake_replicate_client_recv_returns_the_manual_replies_in_order() {
    run(|_| async {
        let rpc = FakeReplicationRpc::default();
        rpc.manual_acks.set(true);
        rpc.ack(FOLLOWER, 1);
        let stream = rpc
            .get_replicate_stream(FOLLOWER, DEFAULT_NAMESPACE, 1, 1, &[])
            .await
            .unwrap();
        stream.send(&append(2)).await.unwrap();
        rpc.reply(FOLLOWER, Ok(None));
        rpc.reply(FOLLOWER, Err(Status::new(Code::Cancelled, "gone")));
        assert_eq!(stream.recv().await.unwrap().unwrap().offset, 1);
        assert!(stream.recv().await.unwrap().is_none());
        assert_eq!(stream.recv().await.unwrap_err().code(), Code::Cancelled);
        assert_eq!(rpc.entries(FOLLOWER)[0].offset, 2);
    });
}

#[test]
fn test_fake_replicate_client_send_fails_from_the_hook() {
    run(|_| async {
        let rpc = FakeReplicationRpc::default();
        *rpc.send.borrow_mut() = Box::new(|_| Err(Status::new(Code::Aborted, "closed")));
        let stream = rpc
            .get_replicate_stream(FOLLOWER, DEFAULT_NAMESPACE, 1, 1, &[])
            .await
            .unwrap();
        assert_eq!(
            stream.send(&append(1)).await.unwrap_err().code(),
            Code::Aborted
        );
        assert!(rpc.appends(FOLLOWER).is_empty());
    });
}

#[test]
fn test_fake_replication_rpc_send_snapshot_fails_by_default() {
    run(|_| async {
        let rpc = FakeReplicationRpc::default();
        let snapshot = rpc.send_snapshot(FOLLOWER, DEFAULT_NAMESPACE, 1, 1, &[]);
        assert_eq!(snapshot.await.err().unwrap().code(), Code::Unimplemented);
        assert_eq!(rpc.snapshots.borrow()[0].follower, FOLLOWER);
        assert_eq!(rpc.open.get(), 0);
    });
}

#[test]
fn test_fake_send_snapshot_client_sends_the_chunks_then_the_end() {
    run(|_| async {
        let rpc = FakeReplicationRpc::default();
        *rpc.send_snapshot.borrow_mut() = Box::new(|_| Ok(()));
        let snapshot = rpc
            .send_snapshot(FOLLOWER, DEFAULT_NAMESPACE, 1, 2, &[])
            .await
            .unwrap();
        assert_eq!(rpc.open.get(), 1);
        let chunk = SnapshotChunk {
            content: vec![1; 10],
            ..Default::default()
        };
        snapshot.send(&chunk).await.unwrap();
        assert!(matches!(rpc.snapshot_event().await, SnapshotEvent::Chunk(sent) if sent == chunk));
        assert!(rpc.try_snapshot_event().is_none());
        rpc.respond_snapshot(Ok(SnapshotResponse {
            ack_offset: 9,
            ..Default::default()
        }));
        assert_eq!(snapshot.close_and_recv().await.unwrap().ack_offset, 9);
        assert!(matches!(rpc.try_snapshot_event(), Some(SnapshotEvent::End)));
        assert_eq!(rpc.snapshot_sends.get(), 1);
        assert_eq!(rpc.open.get(), 0);
    });
}

#[test]
fn test_fake_send_snapshot_client_send_blocks_while_the_snapshot_is_blocked() {
    run(|_| async {
        let rpc = FakeReplicationRpc::default();
        *rpc.send_snapshot.borrow_mut() = Box::new(|_| Ok(()));
        rpc.block_snapshot.set(true);
        let snapshot = rpc
            .send_snapshot(FOLLOWER, DEFAULT_NAMESPACE, 1, 2, &[])
            .await
            .unwrap();
        let chunk = SnapshotChunk::default();
        let mut send = pin!(snapshot.send(&chunk));
        assert!(poll_fn(|cx| Poll::Ready(send.as_mut().poll(cx).is_pending())).await);
        assert_eq!(rpc.snapshot_sends.get(), 1);
        assert!(rpc.try_snapshot_event().is_none());
    });
}

#[test]
fn test_fake_replication_rpc_truncate_returns_the_head_by_default() {
    run(|_| async {
        let rpc = FakeReplicationRpc::default();
        let request = TruncateRequest {
            term: 2,
            head_entry_id: EntryId {
                term: 1,
                offset: 10,
                ..Default::default()
            }
            .into(),
            ..Default::default()
        };
        let response = rpc.truncate(FOLLOWER, &request).await.unwrap();
        assert_eq!(response.head_entry_id, request.head_entry_id);
        *rpc.truncate.borrow_mut() = Box::new(|_, _| Err(Status::new(Code::Internal, "failed")));
        let status = rpc.truncate(FOLLOWER, &request).await.unwrap_err();
        assert_eq!(status.code(), Code::Internal);
        assert_eq!(rpc.truncates.borrow().len(), 2);
        assert_eq!(rpc.truncates.borrow()[1], (FOLLOWER.to_owned(), request));
    });
}
