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

use std::collections::BTreeMap;

use buffa::Message as _;
use oxia_common::rpc::grpc::Code;
use oxia_common::rpc::grpc_server::{Call, GrpcServer, Service};
use serde_json::{Value, json};

use super::*;
use crate::maelstrom::messages::tests::{Buffer, Closed, capture_logs};
use crate::maelstrom::messages::{Parsed, parse_request};
use crate::proto::io::oxia::proto::v1::{GetResponse, PutResponse, Version};
use crate::proto::replication::{
    AddFollowerRequest, BecomeLeaderRequest, DeleteShardRequest, EntryId, GetStatusRequest,
    LogEntry, NewTermRequest, ServingStatus, TruncateRequest,
};
use oxia_dataserver::manifest::Manifest;
use oxia_dataserver::option::Options;
use oxia_dataserver::server::Server;
use roble::FileFs;

#[test]
fn test_maelstrom_grpc_provider_handle_oxia_request_replies_with_response() {
    run(|env| async move {
        let requests = [
            (
                "term-req",
                OxiaProto::NewTermRequest(NewTermRequest::default()),
                "term-resp",
            ),
            (
                "leader-req",
                OxiaProto::BecomeLeaderRequest(BecomeLeaderRequest::default()),
                "leader-resp",
            ),
            (
                "add-follower-req",
                OxiaProto::AddFollowerRequest(AddFollowerRequest::default()),
                "add-follower-resp",
            ),
            (
                "truncate-req",
                OxiaProto::TruncateRequest(TruncateRequest::default()),
                "truncate-resp",
            ),
            (
                "get-status",
                OxiaProto::GetStatusRequest(GetStatusRequest::default()),
                "status",
            ),
            (
                "delete-shard-req",
                OxiaProto::DeleteShardRequest(DeleteShardRequest::default()),
                "delete-shard-resp",
            ),
        ];
        for (msg_id, (msg_type, proto, want)) in (1..).zip(requests) {
            let request = oxia_request("n1", msg_type, msg_id);
            env.provider
                .handle_oxia_request(&request, Some(proto))
                .await;
            let line = env.output.lines().pop().unwrap();
            let (msg_type, msg, _) = parse_request(&line).unwrap();
            assert_eq!(msg_type.to_string(), want);
            let Parsed::Oxia(msg) = msg else {
                panic!("{msg:?}")
            };
            assert_eq!((msg.src.as_str(), msg.dest.as_str()), ("n2", "n1"));
            assert_eq!(msg.body.base.in_reply_to, Some(msg_id));
        }
        let methods: Vec<_> = env
            .fake
            .calls
            .borrow()
            .iter()
            .map(|(method, _)| method.clone())
            .collect();
        assert_eq!(
            methods,
            [
                NEW_TERM,
                BECOME_LEADER,
                ADD_FOLLOWER,
                TRUNCATE,
                GET_STATUS,
                DELETE_SHARD
            ]
        );
        for (_, metadata) in env.fake.calls.borrow().iter() {
            assert_eq!(metadata.get("instance-id").unwrap(), "maelstrom");
        }

        env.provider
            .handle_oxia_request(&oxia_request("n1", "health", 9), None)
            .await;
        let line = env.output.lines().pop().unwrap();
        let (msg_type, _, proto) = parse_request(&line).unwrap();
        assert_eq!(msg_type, MsgType::HealthCheckOk);
        let Some(OxiaProto::HealthCheckOk(process)) = proto else {
            panic!("{proto:?}")
        };
        assert_eq!(process.value, i64::from(std::process::id()));
    });
}

#[test]
fn test_maelstrom_grpc_provider_handle_oxia_request_carries_the_messages() {
    run(|env| async move {
        let request = NewTermRequest {
            namespace: "default".to_owned(),
            term: 4,
            ..NewTermRequest::default()
        };
        env.provider
            .handle_oxia_request(
                &oxia_request("n1", "term-req", 1),
                Some(OxiaProto::NewTermRequest(request.clone())),
            )
            .await;

        assert_eq!(*env.fake.new_terms.borrow(), [request]);
        let (_, _, proto) = parse_request(&env.output.lines()[0]).unwrap();
        let Some(OxiaProto::NewTermResponse(response)) = proto else {
            panic!("{proto:?}")
        };
        assert_eq!(response.head_entry_id.offset, 7);
    });
}

#[test]
fn test_maelstrom_grpc_provider_handle_oxia_request_replies_with_error() {
    run(|env| async move {
        env.fake.fail.set(true);
        let proto = OxiaProto::NewTermRequest(NewTermRequest::default());

        env.provider
            .handle_oxia_request(&oxia_request("n1", "term-req", 3), Some(proto))
            .await;

        let error = error_of(&env.output.lines()[0]);
        assert_eq!(error.body.base.in_reply_to, Some(3));
        assert_eq!(error.body.code, 1000);
        assert_eq!(error.body.text, "rpc error: code = Unavailable desc = down");
    });
}

#[test]
fn test_maelstrom_grpc_provider_handle_oxia_request_replies_error_on_unknown_type() {
    run(|env| async move {
        let proto = OxiaProto::NewTermResponse(NewTermResponse::default());

        env.provider
            .handle_oxia_request(&oxia_request("n1", "term-resp", 3), Some(proto))
            .await;

        let error = error_of(&env.output.lines()[0]);
        assert_eq!(error.body.text, "unknown request type term-resp");
        assert!(env.fake.calls.borrow().is_empty());
    });
}

#[test]
fn test_maelstrom_grpc_provider_handle_oxia_request_fails_on_an_unreachable_server() {
    run(|env| async move {
        let provider = GrpcProvider::new(
            &env.runtime,
            Arc::clone(&env.output_arc),
            "%zz",
            "%zz",
            "maelstrom",
        );
        let proto = OxiaProto::NewTermRequest(NewTermRequest::default());

        provider
            .handle_oxia_request(&oxia_request("n1", "term-req", 3), Some(proto))
            .await;

        let error = error_of(&env.output.lines()[0]);
        assert!(
            error
                .body
                .text
                .starts_with("rpc error: code = InvalidArgument"),
            "{}",
            error.body.text
        );
    });
}

#[test]
fn test_maelstrom_grpc_provider_handle_oxia_request_fails_on_an_undecodable_response() {
    run(|env| async move {
        env.fake.garbage.set(true);
        let proto = OxiaProto::NewTermRequest(NewTermRequest::default());

        env.provider
            .handle_oxia_request(&oxia_request("n1", "term-req", 3), Some(proto))
            .await;

        assert_eq!(error_of(&env.output.lines()[0]).body.code, 1000);
    });
}

#[test]
fn test_maelstrom_grpc_provider_send_response_logs_write_failure() {
    let logs = capture_logs(|| {
        run_with(Closed, |env| async move {
            env.provider
                .handle_oxia_request(&oxia_request("n1", "health", 9), None)
                .await;
        });
    });

    assert!(logs.contains("Failed to send the error"), "{logs}");
}

#[test]
fn test_maelstrom_grpc_provider_handle_client_request_serves_lin_kv_operations() {
    run(|env| async move {
        env.provider.serve_read(&read_message(1)).await;
        env.provider.serve_cas(&cas_message(1, 2, 3)).await;
        env.provider.serve_write(&write_message(1, 2)).await;
        env.provider.serve_read(&read_message(1)).await;
        env.provider.serve_cas(&cas_message(1, 5, 3)).await;
        env.provider.serve_cas(&cas_message(1, 2, 3)).await;
        env.provider.serve_read(&read_message(1)).await;

        let lines: Vec<Value> = env
            .output
            .lines()
            .iter()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let bodies: Vec<_> = lines
            .iter()
            .map(|line| {
                (
                    line["body"]["type"].clone(),
                    line["body"]["code"].clone(),
                    line["body"]["value"].clone(),
                )
            })
            .collect();
        assert_eq!(
            bodies,
            [
                (json!("error"), json!(20), Value::Null),
                (json!("error"), json!(20), Value::Null),
                (json!("write_ok"), Value::Null, Value::Null),
                (json!("read_ok"), Value::Null, json!(2)),
                (json!("error"), json!(22), Value::Null),
                (json!("cas_ok"), Value::Null, Value::Null),
                (json!("read_ok"), Value::Null, json!(3)),
            ]
        );
        for line in &lines {
            assert_eq!(
                (line["src"].as_str(), line["dest"].as_str()),
                (Some("n2"), Some("c1"))
            );
            assert_eq!(line["body"]["in_reply_to"], json!(7));
        }
    });
}

#[test]
fn test_maelstrom_grpc_provider_handle_client_request_applies_writes() {
    run(|env| async move {
        env.provider.serve_write(&write_message(4, 40)).await;
        env.provider.serve_write(&write_message(4, 41)).await;

        let records = env.fake.records.borrow();
        assert_eq!(records.get("4"), Some(&(b"41".to_vec(), 1)));
    });
}

#[test]
fn test_maelstrom_grpc_provider_handle_client_request_fails_on_server_errors() {
    run(|env| async move {
        env.fake
            .records
            .borrow_mut()
            .insert("1".to_owned(), (b"x".to_vec(), 0));
        env.provider.serve_read(&read_message(1)).await;
        env.provider.serve_cas(&cas_message(1, 2, 3)).await;
        env.fake
            .records
            .borrow_mut()
            .insert("1".to_owned(), (b"2".to_vec(), 0));
        env.fake.conflict.set(true);
        env.provider.serve_cas(&cas_message(1, 2, 3)).await;
        env.fake.conflict.set(false);
        env.fake
            .read_status
            .set(Some(PbStatus::SESSION_DOES_NOT_EXIST));
        env.provider.serve_read(&read_message(1)).await;
        env.fake.read_status.set(None);
        env.fake.no_read_response.set(true);
        env.provider.serve_read(&read_message(1)).await;
        env.fake.no_read_response.set(false);
        env.fake.fail.set(true);
        env.provider.serve_write(&write_message(1, 2)).await;
        env.provider.serve_cas(&cas_message(1, 2, 3)).await;

        let texts: Vec<_> = env
            .output
            .lines()
            .iter()
            .map(|line| error_of(line).body.text)
            .collect();
        assert_eq!(texts[0], "invalid stored value \"x\"");
        assert_eq!(texts[1], "invalid stored value \"x\"");
        assert_eq!(
            texts[2],
            "Failed to perform write op: Some(UNEXPECTED_VERSION_ID)"
        );
        assert_eq!(
            texts[3],
            "Failed to perform read op: SESSION_DOES_NOT_EXIST"
        );
        assert_eq!(texts[4], "rpc error: code = Internal desc = no response");
        assert_eq!(texts[5], "rpc error: code = Unavailable desc = down");
        assert_eq!(texts[6], "rpc error: code = Unavailable desc = down");
    });
}

#[test]
fn test_maelstrom_grpc_provider_serve_client_request_logs_write_failure() {
    let logs = capture_logs(|| {
        run_with(Closed, |env| async move {
            env.provider.serve_write(&write_message(1, 2)).await;
            env.provider.serve_read(&read_message(1)).await;
            env.provider.serve_cas(&cas_message(1, 2, 3)).await;
        });
    });

    assert_eq!(
        logs.matches("Failed to send the error").count(),
        3,
        "{logs}"
    );
}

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
    Runtime::block_on_compio(|_| async {
        let mut manifest = Manifest::open(FileFs, &db).await.unwrap();
        manifest.set_instance_id("maelstrom").await.unwrap();
    })
    .unwrap();
    let mut options = Options::default();
    options.server.cores = 1;
    options.server.public.bind_address = "127.0.0.1:0".to_owned();
    options.server.internal.bind_address = "127.0.0.1:0".to_owned();
    options.storage.database.dir = db;
    options.storage.wal.dir = dir.join("wal");
    options.observability.metric.enabled = Some(false);
    let server = Server::try_new(options).unwrap();
    let (internal, public) = (server.internal_port(), server.public_port());

    Runtime::block_on_compio(|runtime| async move {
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
    })
    .unwrap();
    server.close().unwrap();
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

struct Env<W> {
    runtime: Runtime,
    output: Buffer,
    output_arc: Arc<Output<W>>,
    provider: Rc<GrpcProvider<W>>,
    fake: Rc<FakeDataServer>,
}

fn run<F: Future<Output = ()>>(test: impl FnOnce(Rc<Env<Buffer>>) -> F) {
    let buffer = Buffer::default();
    run_env(buffer.clone(), buffer, test);
}

fn run_with<W: io::Write + 'static, F: Future<Output = ()>>(
    writer: W,
    test: impl FnOnce(Rc<Env<W>>) -> F,
) {
    run_env(writer, Buffer::default(), test);
}

fn run_env<W: io::Write + 'static, F: Future<Output = ()>>(
    writer: W,
    buffer: Buffer,
    test: impl FnOnce(Rc<Env<W>>) -> F,
) {
    Runtime::block_on_compio(|runtime| async move {
        let fake = Rc::new(FakeDataServer::default());
        let server = GrpcServer::start(
            &runtime,
            "test",
            "127.0.0.1:0",
            Rc::clone(&fake),
            None,
            None,
        )
        .await
        .unwrap();
        let address = format!("127.0.0.1:{}", server.port());
        let output = Arc::new(Output::new("n2", writer));
        let provider = GrpcProvider::new(
            &runtime,
            Arc::clone(&output),
            &address,
            &address,
            "maelstrom",
        );
        let env = Rc::new(Env {
            runtime,
            output: buffer,
            output_arc: output,
            provider,
            fake,
        });
        test(Rc::clone(&env)).await;
        env.provider.pool.close();
        server.close().await;
    })
    .unwrap();
}

async fn wait_for(runtime: &Runtime, done: impl Fn() -> bool) {
    for _ in 0..500 {
        if done() {
            return;
        }
        runtime.sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out");
}

fn oxia_request(src: &str, msg_type: &str, msg_id: i64) -> Message<OxiaMessage> {
    Message {
        src: src.to_owned(),
        dest: "n2".to_owned(),
        body: OxiaMessage {
            base: BaseMessageBody {
                msg_type: serde_json::from_value(json!(msg_type)).unwrap(),
                msg_id,
                in_reply_to: None,
            },
            oxia_msg: Value::Null,
        },
        ..Message::default()
    }
}

fn append_message(src: &str, stream_id: i64, seq: i64) -> Message<OxiaStreamMessage> {
    Message {
        src: src.to_owned(),
        dest: "n2".to_owned(),
        body: OxiaStreamMessage {
            base: BaseMessageBody {
                msg_type: MsgType::Append,
                msg_id: seq + 100,
                in_reply_to: None,
            },
            oxia_msg: Value::Null,
            stream_id,
            seq,
        },
        ..Message::default()
    }
}

fn entry_append(offset: i64) -> Append {
    Append {
        term: 1,
        entry: LogEntry {
            term: 1,
            offset,
            ..LogEntry::default()
        }
        .into(),
        ..Append::default()
    }
}

fn require_stream_error(line: &str, dest: &str, stream_id: i64) {
    let (msg_type, msg, _) = parse_request(line).unwrap();
    assert_eq!(msg_type, MsgType::StreamError, "{line}");
    let Parsed::OxiaStream(msg) = msg else {
        panic!("{msg:?}")
    };
    assert_eq!((msg.dest.as_str(), msg.body.stream_id), (dest, stream_id));
}

fn error_of(line: &str) -> Message<crate::maelstrom::messages::ErrorResponse> {
    let (_, msg, _) = parse_request(line).unwrap();
    let Parsed::Error(error) = msg else {
        panic!("{line}")
    };
    error
}

fn base(msg_type: MsgType) -> BaseMessageBody {
    BaseMessageBody {
        msg_type,
        msg_id: 7,
        in_reply_to: None,
    }
}

fn write_message(key: i64, value: i64) -> Message<Write> {
    client_message(Write {
        base: base(MsgType::Write),
        key,
        value,
    })
}

fn read_message(key: i64) -> Message<Read> {
    client_message(Read {
        base: base(MsgType::Read),
        key,
    })
}

fn cas_message(key: i64, from: i64, to: i64) -> Message<Cas> {
    client_message(Cas {
        base: base(MsgType::Cas),
        key,
        from,
        to,
    })
}

fn client_message<B>(body: B) -> Message<B> {
    Message {
        id: 0,
        src: "c1".to_owned(),
        dest: "n2".to_owned(),
        body,
    }
}

#[derive(Debug, Default)]
pub(crate) struct FakeDataServer {
    calls: RefCell<Vec<(String, HeaderMap)>>,
    new_terms: RefCell<Vec<NewTermRequest>>,
    pub(crate) appends: RefCell<Vec<Append>>,
    pub(crate) records: RefCell<BTreeMap<String, (Vec<u8>, i64)>>,
    fail: Cell<bool>,
    garbage: Cell<bool>,
    end_replicate: Cell<bool>,
    conflict: Cell<bool>,
    no_read_response: Cell<bool>,
    read_status: Cell<Option<PbStatus>>,
}

impl FakeDataServer {
    async fn serve(&self, call: &mut Call<'_>) -> Result<(), Status> {
        let method = call.method().to_owned();
        self.calls
            .borrow_mut()
            .push((method.clone(), call.metadata().clone()));
        if self.fail.get() {
            return Err(Status::new(Code::Unavailable, "down"));
        }
        if method == REPLICATE {
            if self.end_replicate.get() {
                return Ok(());
            }
            while let Some(message) = call.requests.next().await? {
                let append = Append::decode_from_slice(&message).unwrap();
                let ack = Ack {
                    offset: append.entry.offset,
                    ..Ack::default()
                };
                self.appends.borrow_mut().push(append);
                call.responses
                    .send(Bytes::from(ack.encode_to_vec()))
                    .await?;
            }
            return Ok(());
        }
        let request = call.requests.single().await?;
        let response = match method.as_str() {
            _ if self.garbage.get() => vec![0xff],
            NEW_TERM => {
                self.new_terms
                    .borrow_mut()
                    .push(NewTermRequest::decode_from_slice(&request).unwrap());
                let head = EntryId {
                    term: 1,
                    offset: 7,
                    ..EntryId::default()
                };
                NewTermResponse {
                    head_entry_id: head.into(),
                    ..NewTermResponse::default()
                }
                .encode_to_vec()
            }
            WRITE => self
                .write(&WriteRequest::decode_from_slice(&request).unwrap())
                .encode_to_vec(),
            READ if self.no_read_response.get() => return Ok(()),
            READ => self
                .read(&ReadRequest::decode_from_slice(&request).unwrap())
                .encode_to_vec(),
            _ => Vec::new(),
        };
        call.responses.send(Bytes::from(response)).await
    }

    fn write(&self, request: &WriteRequest) -> WriteResponse {
        let put = &request.puts[0];
        let mut records = self.records.borrow_mut();
        let current = records.get(&put.key).map(|(_, version)| *version);
        let status = if self.conflict.get()
            || (put.expected_version_id.is_some() && put.expected_version_id != current)
        {
            PbStatus::UNEXPECTED_VERSION_ID
        } else {
            records.insert(
                put.key.clone(),
                (put.value.clone(), current.map_or(0, |version| version + 1)),
            );
            PbStatus::OK
        };
        WriteResponse {
            puts: vec![PutResponse {
                status: status.into(),
                ..PutResponse::default()
            }],
            ..WriteResponse::default()
        }
    }

    fn read(&self, request: &ReadRequest) -> PbReadResponse {
        let records = self.records.borrow();
        let get = match records.get(&request.gets[0].key) {
            _ if self.read_status.get().is_some() => GetResponse {
                status: self.read_status.get().unwrap().into(),
                ..GetResponse::default()
            },
            Some((value, version)) => GetResponse {
                status: PbStatus::OK.into(),
                value: Some(value.clone()),
                version: Version {
                    version_id: *version,
                    ..Version::default()
                }
                .into(),
                ..GetResponse::default()
            },
            None => GetResponse {
                status: PbStatus::KEY_NOT_FOUND.into(),
                ..GetResponse::default()
            },
        };
        PbReadResponse {
            gets: vec![get],
            ..PbReadResponse::default()
        }
    }
}

impl Service for FakeDataServer {
    async fn call<'a>(&'a self, mut call: Call<'a>) -> Status {
        match self.serve(&mut call).await {
            Ok(()) => Status::new(Code::Ok, ""),
            Err(status) => status,
        }
    }
}
