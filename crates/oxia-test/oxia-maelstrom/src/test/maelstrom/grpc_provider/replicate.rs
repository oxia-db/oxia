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

use super::*;
use std::sync::Arc;

use crate::maelstrom::grpc_provider::GrpcProvider;
use crate::maelstrom::grpc_provider::grpc_provider::REPLICATE;
use crate::maelstrom::grpc_provider::tests::*;
use crate::maelstrom::messages::tests::{Buffer, Closed, capture_logs};
use crate::maelstrom::messages::{MsgType, Output, OxiaProto};
use crate::maelstrom::messages::{Parsed, parse_request};
use crate::proto::replication::Ack;
use crate::proto::replication::{
    BecomeLeaderRequest, GetStatusRequest, NewTermRequest, ServingStatus,
};
use oxia_dataserver::manifest::Manifest;
use oxia_dataserver::option::Options;
use oxia_dataserver::server::Server;
use roble::FileFs;

#[test]
fn test_maelstrom_grpc_provider_handle_stream_error_closes_stream() {
    run(|env| async move {
        env.provider
            .handle_oxia_stream_request(&append_message("n3", 5, 0), entry_append(0));
        wait_for(&env.runtime, || env.output.lines().len() == 1).await;

        env.provider.handle_stream_error("n3", 5);
        env.provider.handle_stream_error("n3", 6);

        wait_for(&env.runtime, || env.output.lines().len() == 2).await;
        require_stream_error(&env.output.lines()[1], "n3", 5);
        assert!(env.provider.replicate_streams.borrow().is_empty());
        env.provider
            .handle_oxia_stream_request(&append_message("n3", 5, 1), entry_append(1));
        require_stream_error(&env.output.lines()[2], "n3", 5);
    });
}

#[test]
fn test_maelstrom_replicate_server_stream_send_acks_to_leader() {
    run(|env| async move {
        env.provider
            .handle_oxia_stream_request(&append_message("n3", 5, 0), entry_append(10));
        wait_for(&env.runtime, || env.output.lines().len() == 1).await;

        let (msg_type, msg, proto) = parse_request(&env.output.lines()[0]).unwrap();
        assert_eq!(msg_type, MsgType::Ack);
        let Parsed::OxiaStream(msg) = msg else {
            panic!("{msg:?}")
        };
        assert_eq!(
            (msg.src.as_str(), msg.dest.as_str(), msg.body.stream_id),
            ("n2", "n3", 5)
        );
        assert_eq!(
            proto,
            Some(OxiaProto::Ack(Ack {
                offset: 10,
                ..Ack::default()
            }))
        );
    });
}

#[test]
fn test_maelstrom_replicate_server_stream_context_carries_shard() {
    run(|env| async move {
        env.provider
            .handle_oxia_stream_request(&append_message("n3", 5, 0), entry_append(0));
        wait_for(&env.runtime, || env.output.lines().len() == 1).await;

        let calls = env.fake.calls.borrow();
        let (method, metadata) = &calls[0];
        assert_eq!(method, REPLICATE);
        assert_eq!(metadata.get("shard-id").unwrap(), "0");
        assert_eq!(metadata.get("namespace").unwrap(), "default");
        assert_eq!(metadata.get("term").unwrap(), "1");
        assert_eq!(metadata.get("instance-id").unwrap(), "maelstrom");
    });
}

#[test]
fn test_maelstrom_replicate_server_stream_closes_when_the_server_ends_it() {
    run(|env| async move {
        env.fake.fail.set(true);

        env.provider
            .handle_oxia_stream_request(&append_message("n3", 5, 0), entry_append(0));

        wait_for(&env.runtime, || env.output.lines().len() == 1).await;
        require_stream_error(&env.output.lines()[0], "n3", 5);
    });
}

#[test]
fn test_maelstrom_replicate_server_stream_closes_when_the_server_ends_it_without_error() {
    run(|env| async move {
        env.fake.end_replicate.set(true);

        env.provider
            .handle_oxia_stream_request(&append_message("n3", 5, 0), entry_append(0));

        wait_for(&env.runtime, || env.output.lines().len() == 1).await;
        require_stream_error(&env.output.lines()[0], "n3", 5);
    });
}

#[test]
fn test_maelstrom_replicate_server_stream_closes_when_the_server_is_unreachable() {
    run(|env| async move {
        let provider = GrpcProvider::new(
            &env.runtime,
            Arc::clone(&env.output_arc),
            "%zz",
            "%zz",
            "maelstrom",
        );

        provider.handle_oxia_stream_request(&append_message("n3", 5, 0), entry_append(0));

        wait_for(&env.runtime, || env.output.lines().len() == 1).await;
        require_stream_error(&env.output.lines()[0], "n3", 5);
    });
}

#[test]
fn test_maelstrom_replicate_server_stream_closes_when_acks_cant_be_sent() {
    let logs = capture_logs(|| {
        run_with(Closed, |env| async move {
            env.provider
                .handle_oxia_stream_request(&append_message("n3", 5, 0), entry_append(0));
            wait_for(&env.runtime, || {
                env.provider.replicate_streams.borrow().is_empty()
            })
            .await;
        });
    });

    assert!(logs.contains("failed to call replicate"), "{logs}");
}

#[test]
fn test_maelstrom_replicate_server_stream_keeps_the_leader_of_a_newer_term() {
    let dir = std::env::temp_dir().join(format!(
        "oxia-maelstrom-stale-leader-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let db = dir.join("db");
    oxia_rt::Runtime::block_on_compio(|_| async {
        let manifest = Manifest::open(FileFs, &db).await.unwrap();
        manifest.set_instance_id("maelstrom").await.unwrap();
    })
    .expect("compio starts");
    let mut options = Options::default();
    options.server.cores = 1;
    options.server.public.bind_address = "127.0.0.1:0".to_owned();
    options.server.internal.bind_address = "127.0.0.1:0".to_owned();
    options.storage.database.dir = db;
    options.storage.wal.dir = dir.join("wal");
    options.observability.metric.enabled = Some(false);
    oxia_rt::Runtime::block_on_compio(|runtime| async move {
        let server = Server::start(options).await.unwrap();
        let (internal, public) = (server.internal_port(), server.public_port());
        let buffer = Buffer::default();
        let output = Arc::new(Output::new("n2", buffer.clone()));
        let internal = format!("127.0.0.1:{internal}");
        let public = format!("127.0.0.1:{public}");
        let provider = GrpcProvider::new(&runtime, output, &internal, &public, "maelstrom");
        let new_term = NewTermRequest {
            namespace: "default".to_owned(),
            term: 1,
            ..NewTermRequest::default()
        };
        provider
            .handle_oxia_request(
                &oxia_request("n1", "term-req", 1),
                Some(OxiaProto::NewTermRequest(new_term)),
            )
            .await;
        let become_leader = BecomeLeaderRequest {
            namespace: "default".to_owned(),
            term: 1,
            replication_factor: 1,
            ..BecomeLeaderRequest::default()
        };
        provider
            .handle_oxia_request(
                &oxia_request("n1", "leader-req", 2),
                Some(OxiaProto::BecomeLeaderRequest(become_leader)),
            )
            .await;

        let mut stale = entry_append(0);
        stale.term = 0;
        provider.handle_oxia_stream_request(&append_message("n3", 5, 0), stale);
        wait_for(&runtime, || {
            buffer
                .lines()
                .iter()
                .any(|line| line.contains("stream-error"))
        })
        .await;

        provider
            .handle_oxia_request(
                &oxia_request("n1", "get-status", 3),
                Some(OxiaProto::GetStatusRequest(GetStatusRequest::default())),
            )
            .await;
        let (_, _, proto) = parse_request(&buffer.lines().pop().unwrap()).unwrap();
        let Some(OxiaProto::GetStatusResponse(status)) = proto else {
            panic!("{proto:?}")
        };
        assert_eq!(
            (status.term, status.status),
            (1, ServingStatus::LEADER.into())
        );
        provider.pool.close();
        server.close().await.unwrap();
    })
    .expect("compio starts");
    let _ = std::fs::remove_dir_all(&dir);
}
#[test]
fn test_maelstrom_replicate_server_stream_send_fails_once_closed() {
    let output = Output::new("n2", Buffer::default());
    let (stream, _requests) = ReplicateServerStream::new("n3", 5, 1);
    stream.close();

    assert_eq!(
        stream.send(&output, &Ack::default()),
        Err("replicate stream is closed".to_owned())
    );
}

#[test]
fn test_maelstrom_replicate_server_stream_recv_discards_entries_after_close() {
    run(|env| async move {
        let (stream, mut requests) = ReplicateServerStream::new("n3", 5, 1);
        stream.deliver(&env.runtime, 0, entry_append(0));
        stream.close();
        stream.deliver(&env.runtime, 1, entry_append(1));

        assert_eq!(requests.try_recv().unwrap(), entry_append(0));
        assert!(requests.try_recv().is_err());
    });
}

#[test]
fn test_maelstrom_replicate_server_stream_deliver_skips_duplicates() {
    run(|env| async move {
        let (stream, mut requests) = ReplicateServerStream::new("n3", 5, 1);
        stream.deliver(&env.runtime, 0, entry_append(0));
        stream.deliver(&env.runtime, 0, entry_append(0));
        stream.deliver(&env.runtime, 1, entry_append(1));

        assert_eq!(requests.try_recv().unwrap(), entry_append(0));
        assert_eq!(requests.try_recv().unwrap(), entry_append(1));
        assert!(requests.try_recv().is_err());
    });
}

#[test]
fn test_maelstrom_replicate_server_stream_deliver_closes_stream_on_overflow() {
    let logs = capture_logs(|| {
        run(|env| async move {
            let (stream, _requests) = ReplicateServerStream::new("n3", 5, 1);
            for seq in 0..=i64::try_from(REPLICATE_STREAM_CAPACITY).unwrap() {
                stream.deliver(&env.runtime, seq, entry_append(seq));
            }

            assert!(stream.is_closed());
        });
    });

    assert!(
        logs.contains("Replicate stream buffer overflow, closing stream"),
        "{logs}"
    );
}

#[test]
fn test_maelstrom_replicate_server_stream_on_gap_timeout_ignores_closed_stream() {
    run(|env| async move {
        let (stream, _requests) = ReplicateServerStream::new("n3", 5, 1);
        stream.deliver(&env.runtime, 1, entry_append(1));
        stream.close();

        stream.on_gap_timeout(0);

        assert!(stream.is_closed());
        assert_eq!(stream.early.borrow().len(), 1);
    });
}

#[test]
fn test_maelstrom_replicate_server_stream_on_gap_timeout_ignores_a_filled_gap() {
    run(|env| async move {
        let (stream, _requests) = ReplicateServerStream::new("n3", 5, 1);
        stream.deliver(&env.runtime, 2, entry_append(2));
        stream.deliver(&env.runtime, 0, entry_append(0));

        stream.on_gap_timeout(0);

        assert!(!stream.is_closed());
    });
}

#[test]
fn test_replicate_stream_delivers_entries_in_send_order() {
    run(|env| async move {
        for seq in [2, 0, 3, 1, 4] {
            env.provider
                .handle_oxia_stream_request(&append_message("n3", 5, seq), entry_append(seq));
        }

        wait_for(&env.runtime, || env.fake.appends.borrow().len() == 5).await;
        let offsets: Vec<_> = env
            .fake
            .appends
            .borrow()
            .iter()
            .map(|append| append.entry.offset)
            .collect();
        assert_eq!(offsets, [0, 1, 2, 3, 4]);
        env.runtime.sleep(REPLICATE_STREAM_GAP_TIMEOUT * 2).await;
        assert!(
            env.output
                .lines()
                .iter()
                .all(|line| !line.contains("stream-error"))
        );
    });
}

#[test]
fn test_replicate_stream_resets_when_appends_are_lost() {
    let logs = capture_logs(|| {
        run(|env| async move {
            env.provider
                .handle_oxia_stream_request(&append_message("n3", 5, 0), entry_append(0));
            env.provider
                .handle_oxia_stream_request(&append_message("n3", 5, 2), entry_append(2));

            wait_for(&env.runtime, || {
                env.output
                    .lines()
                    .iter()
                    .any(|line| line.contains("stream-error"))
            })
            .await;
            let offsets: Vec<_> = env
                .fake
                .appends
                .borrow()
                .iter()
                .map(|append| append.entry.offset)
                .collect();
            assert_eq!(offsets, [0]);
        });
    });

    assert!(
        logs.contains("Replicate stream lost appends, resetting it"),
        "{logs}"
    );
}
