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

use buffa::Message;
use oxia_error::{Code, Status};
use oxia_proto::DEFAULT_NAMESPACE;
use oxia_proto::replication::{EntryId, SnapshotChunk, SnapshotResponse, TruncateRequest};
use oxia_rpc::headers::METADATA_SPLIT_HASH_RANGE_MIN;

use super::fixtures::*;
use crate::transport::*;

#[compio::test]
async fn test_fake_replication_provider_get_replicate_stream_acks_each_entry() {
    let provider = FakeReplicationProvider::default();
    let metadata = [(METADATA_SPLIT_HASH_RANGE_MIN, "5".to_owned())];
    let stream = provider
        .get_replicate_stream(FOLLOWER, DEFAULT_NAMESPACE, 3, 4, &metadata)
        .await
        .unwrap();
    assert_eq!(provider.open.get(), 1);
    let opened = provider.streams.borrow()[0].clone();
    assert_eq!(opened.follower, FOLLOWER);
    assert_eq!(opened.namespace, DEFAULT_NAMESPACE);
    assert_eq!((opened.shard, opened.term), (3, 4));
    assert_eq!(opened.metadata, metadata);
    stream.send(append(7).encode_to_bytes()).await.unwrap();
    stream.send(append(8).encode_to_bytes()).await.unwrap();
    assert_eq!(stream.recv().await.unwrap().unwrap().offset, 7);
    assert_eq!(stream.recv().await.unwrap().unwrap().offset, 8);
    assert_eq!(provider.sent(FOLLOWER), [7, 8]);
    assert_eq!(provider.append(FOLLOWER, 1).await.commit_offset, 7);
    drop(stream);
    assert_eq!(provider.open.get(), 0);
}

#[compio::test]
async fn test_fake_replication_provider_get_replicate_stream_fails_from_the_hook() {
    let provider = FakeReplicationProvider::default();
    *provider.get_replicate_stream.borrow_mut() =
        Box::new(|_| Err(Status::new(Code::Unavailable, "down")));
    let stream = provider.get_replicate_stream(FOLLOWER, DEFAULT_NAMESPACE, 1, 1, &[]);
    assert_eq!(stream.await.err().unwrap().code(), Code::Unavailable);
    assert_eq!(provider.streams.borrow().len(), 1);
    assert_eq!(provider.open.get(), 0);
}

#[compio::test]
async fn test_fake_replicate_client_recv_returns_the_manual_replies_in_order() {
    let provider = FakeReplicationProvider::default();
    provider.manual_acks.set(true);
    provider.ack(FOLLOWER, 1);
    let stream = provider
        .get_replicate_stream(FOLLOWER, DEFAULT_NAMESPACE, 1, 1, &[])
        .await
        .unwrap();
    stream.send(append(2).encode_to_bytes()).await.unwrap();
    provider.reply(FOLLOWER, Ok(None));
    provider.reply(FOLLOWER, Err(Status::new(Code::Cancelled, "gone")));
    assert_eq!(stream.recv().await.unwrap().unwrap().offset, 1);
    assert_eq!(stream.recv().await.unwrap(), None);
    assert_eq!(stream.recv().await.unwrap_err().code(), Code::Cancelled);
    assert_eq!(provider.entries(FOLLOWER)[0].offset, 2);
}

#[compio::test]
async fn test_fake_replicate_client_send_fails_from_the_hook() {
    let provider = FakeReplicationProvider::default();
    *provider.send.borrow_mut() = Box::new(|_| Err(Status::new(Code::Aborted, "closed")));
    let stream = provider
        .get_replicate_stream(FOLLOWER, DEFAULT_NAMESPACE, 1, 1, &[])
        .await
        .unwrap();
    assert_eq!(
        stream
            .send(append(1).encode_to_bytes())
            .await
            .unwrap_err()
            .code(),
        Code::Aborted
    );
    assert!(provider.appends(FOLLOWER).is_empty());
}

#[compio::test]
async fn test_fake_replication_provider_send_snapshot_fails_by_default() {
    let provider = FakeReplicationProvider::default();
    let snapshot = provider.send_snapshot(FOLLOWER, DEFAULT_NAMESPACE, 1, 1, &[]);
    assert_eq!(snapshot.await.err().unwrap().code(), Code::Unimplemented);
    assert_eq!(provider.snapshots.borrow()[0].follower, FOLLOWER);
    assert_eq!(provider.open.get(), 0);
}

#[compio::test]
async fn test_fake_send_snapshot_client_sends_the_chunks_then_the_end() {
    let provider = FakeReplicationProvider::default();
    *provider.send_snapshot.borrow_mut() = Box::new(|_| Ok(()));
    let snapshot = provider
        .send_snapshot(FOLLOWER, DEFAULT_NAMESPACE, 1, 2, &[])
        .await
        .unwrap();
    assert_eq!(provider.open.get(), 1);
    let chunk = SnapshotChunk {
        content: vec![1; 10],
        ..Default::default()
    };
    snapshot.send(&chunk).await.unwrap();
    assert!(matches!(provider.snapshot_event().await, SnapshotEvent::Chunk(sent) if sent == chunk));
    assert!(provider.try_snapshot_event().is_none());
    provider.respond_snapshot(Ok(SnapshotResponse {
        ack_offset: 9,
        ..Default::default()
    }));
    assert_eq!(snapshot.close_and_recv().await.unwrap().ack_offset, 9);
    assert!(matches!(
        provider.try_snapshot_event(),
        Some(SnapshotEvent::End)
    ));
    assert_eq!(provider.snapshot_sends.get(), 1);
    assert_eq!(provider.open.get(), 0);
}

#[compio::test]
async fn test_fake_send_snapshot_client_send_blocks_while_the_snapshot_is_blocked() {
    let provider = FakeReplicationProvider::default();
    *provider.send_snapshot.borrow_mut() = Box::new(|_| Ok(()));
    provider.block_snapshot.set(true);
    let snapshot = provider
        .send_snapshot(FOLLOWER, DEFAULT_NAMESPACE, 1, 2, &[])
        .await
        .unwrap();
    let chunk = SnapshotChunk::default();
    let mut send = pin!(snapshot.send(&chunk));
    assert!(poll_fn(|cx| Poll::Ready(send.as_mut().poll(cx).is_pending())).await);
    assert_eq!(provider.snapshot_sends.get(), 1);
    assert!(provider.try_snapshot_event().is_none());
}

#[compio::test]
async fn test_fake_replication_provider_truncate_returns_the_head_by_default() {
    let provider = FakeReplicationProvider::default();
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
    let truncated = provider.truncate(FOLLOWER, request.clone());
    let response = truncated.await.unwrap();
    assert_eq!(response.head_entry_id, request.head_entry_id);
    *provider.truncate.borrow_mut() = Box::new(|_, _| Err(Status::new(Code::Internal, "failed")));
    let refused = provider.truncate(FOLLOWER, request.clone());
    let status = refused.await.unwrap_err();
    assert_eq!(status.code(), Code::Internal);
    assert_eq!(provider.truncates.borrow().len(), 2);
    assert_eq!(
        provider.truncates.borrow()[1],
        (FOLLOWER.to_owned(), request)
    );
}
