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

use oxia_config::DEFAULT_NAMESPACE;
use oxia_error::Code;
use oxia_error::ProtocolError;
use oxia_proto::replication::{Append, EntryId, SnapshotChunk, TruncateRequest};

use super::fixtures::*;
use crate::rpc::rpc_provider::rpc_provider::*;

#[test]
fn test_replication_rpc_provider_get_replicate_stream_invalid_target() {
    run(|_| async move {
        let provider = ReplicationRpcProvider::new(None, String::new);
        let stream = provider.get_replicate_stream(INVALID_TARGET, DEFAULT_NAMESPACE, 1, 1, &[]);
        assert!(stream.await.is_err());
        provider.close().await;
    });
}

#[test]
fn test_replication_rpc_provider_send_snapshot_invalid_target() {
    run(|_| async move {
        let provider = ReplicationRpcProvider::new(None, String::new);
        let stream = provider.send_snapshot(INVALID_TARGET, DEFAULT_NAMESPACE, 1, 1, &[]);
        assert!(stream.await.is_err());
        provider.close().await;
    });
}

#[test]
fn test_replication_rpc_provider_truncate() {
    run(|runtime| async move {
        let (server, fake) = start(&runtime).await;
        let provider = ReplicationRpcProvider::new(None, || "instance-1".to_owned());
        let request = TruncateRequest {
            namespace: DEFAULT_NAMESPACE.into(),
            shard: 1,
            term: 2,
            head_entry_id: EntryId {
                term: 1,
                offset: 10,
                ..Default::default()
            }
            .into(),
            ..Default::default()
        };
        let response = provider.truncate(&target(&server), &request).await.unwrap();
        let head = response.head_entry_id.as_option().unwrap();
        assert_eq!((head.term, head.offset), (2, 9));
        // The same, through the trait of the leaders' calls
        let response = ReplicationRpc::truncate(&*provider, &target(&server), &request)
            .await
            .unwrap();
        assert_eq!(response.head_entry_id.offset, 9);
        assert_eq!(fake.events(), [r#"truncate Some("instance-1")"#; 2]);
        provider.close().await;
        server.close().await;
    });
}

#[test]
fn test_replication_rpc_provider_truncate_error() {
    run(|runtime| async move {
        let (server, fake) = start(&runtime).await;
        fake.fail.set(true);
        let provider = ReplicationRpcProvider::new(None, String::new);
        let request = TruncateRequest {
            term: 1,
            ..Default::default()
        };
        let status = provider
            .truncate(&target(&server), &request)
            .await
            .unwrap_err();
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::InvalidTerm)
        );
        provider.close().await;
        server.close().await;
    });
}

#[test]
fn test_replication_rpc_provider_ack_that_does_not_decode() {
    run(|runtime| async move {
        let (server, fake) = start(&runtime).await;
        fake.fail.set(true);
        let provider = ReplicationRpcProvider::new(None, String::new);
        let follower = target(&server);
        let stream = provider.get_replicate_stream(&follower, "ns", 1, 1, &[]);
        let stream = stream.await.unwrap();
        ReplicateClient::send(&stream, &Append::default())
            .await
            .unwrap();
        let status = ReplicateClient::recv(&stream).await.unwrap_err();
        assert_eq!(status.code(), Code::Internal);
        provider.close().await;
        server.close().await;
    });
}

#[test]
fn test_replication_rpc_provider_truncate_invalid_target() {
    run(|_| async move {
        let provider = ReplicationRpcProvider::new(None, String::new);
        let request = TruncateRequest {
            term: 1,
            ..Default::default()
        };
        assert!(provider.truncate(INVALID_TARGET, &request).await.is_err());
        provider.close().await;
    });
}

#[test]
fn test_replication_rpc_provider_get_replicate_stream_streams_the_appends_and_the_acks() {
    run(|runtime| async move {
        let (server, fake) = start(&runtime).await;
        let provider = ReplicationRpcProvider::new(None, || "instance-1".to_owned());
        let metadata = [("split-hash-range-min", "5".to_owned())];
        let follower = target(&server);
        let stream = provider
            .get_replicate_stream(&follower, "ns", 3, 4, &metadata)
            .await
            .unwrap();
        for offset in [7, 8] {
            let append = Append {
                commit_offset: offset,
                ..Default::default()
            };
            ReplicateClient::send(&stream, &append).await.unwrap();
            assert_eq!(
                ReplicateClient::recv(&stream)
                    .await
                    .unwrap()
                    .unwrap()
                    .offset,
                offset
            );
        }
        assert!(ReplicateClient::recv(&stream).await.unwrap().is_none());
        assert_eq!(
            fake.events(),
            [
                r#"replicate Some("ns") Some("3") Some("4") Some("5") Some("instance-1")"#,
                "replicate ended"
            ]
        );
        provider.close().await;
        server.close().await;
    });
}

#[test]
fn test_replication_rpc_provider_get_replicate_stream_refuses_malformed_metadata() {
    run(|_| async move {
        let provider = ReplicationRpcProvider::new(None, String::new);
        let metadata = [("split-hash-range-min", "bad\nvalue".to_owned())];
        let stream = provider.get_replicate_stream("127.0.0.1:1", "ns", 3, 4, &metadata);
        assert_eq!(stream.await.unwrap_err().code(), Code::Internal);
        provider.close().await;
    });
}

#[test]
fn test_replication_rpc_provider_send_snapshot_sends_the_chunks() {
    run(|runtime| async move {
        let (server, fake) = start(&runtime).await;
        let provider = ReplicationRpcProvider::new(None, String::new);
        let follower = target(&server);
        let stream = provider
            .send_snapshot(&follower, "ns", 3, 4, &[])
            .await
            .unwrap();
        for _ in 0..3 {
            let chunk = SnapshotChunk {
                content: vec![1; 100_000],
                ..Default::default()
            };
            SendSnapshotClient::send(&stream, &chunk).await.unwrap();
        }
        let response = SendSnapshotClient::close_and_recv(stream).await.unwrap();
        assert_eq!(response.ack_offset, 3);
        assert_eq!(
            fake.events(),
            [r#"snapshot Some("ns") Some("3") Some("4") None Some("")"#]
        );
        provider.close().await;
        server.close().await;
    });
}

#[test]
fn test_replicate_client_drop_cancels_the_call() {
    run(|runtime| async move {
        let (server, fake) = start(&runtime).await;
        let provider = ReplicationRpcProvider::new(None, String::new);
        let follower = target(&server);
        let stream = provider
            .get_replicate_stream(&follower, "ns", 3, 4, &[])
            .await
            .unwrap();
        let append = Append {
            commit_offset: 1,
            ..Default::default()
        };
        ReplicateClient::send(&stream, &append).await.unwrap();
        assert!(ReplicateClient::recv(&stream).await.unwrap().is_some());
        drop(stream);
        for _ in 0..10_000 {
            if fake
                .events()
                .last()
                .is_some_and(|event| event == "replicate ended")
            {
                break;
            }
            runtime.sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(fake.events().last().unwrap(), "replicate ended");
        provider.close().await;
        server.close().await;
    });
}

/// A follower whose port refuses the connection fails the open of each call.
#[test]
fn test_replication_rpc_provider_calls_to_a_refused_port() {
    run(|_| async move {
        let refused = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.local_addr().unwrap().to_string()
        };
        let provider = ReplicationRpcProvider::new(None, String::new);
        let request = TruncateRequest {
            term: 1,
            ..Default::default()
        };
        let status = provider.truncate(&refused, &request).await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable, "{status}");
        let stream = provider.get_replicate_stream(&refused, DEFAULT_NAMESPACE, 1, 1, &[]);
        assert!(stream.await.is_err());
        provider.close().await;
    });
}
