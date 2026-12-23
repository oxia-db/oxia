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

use std::future::Future;

use serde_json::{Value, json};

use super::*;
use crate::maelstrom::messages::tests::{Buffer, Closed};
use crate::maelstrom::messages::{Parsed, parse_request};
use crate::proto::replication::{EntryId, TruncateResponse};

#[test]
fn test_maelstrom_replication_rpc_provider_get_replicate_stream_notifies_follower_on_close() {
    run(|env| async move {
        let client = env.open("n3").await;
        let stream_id = client.stream_id;

        drop(client);

        let (msg_type, msg, _) = parse_request(&env.buffer.lines()[0]).unwrap();
        assert_eq!(msg_type, MsgType::StreamError);
        let Parsed::OxiaStream(msg) = msg else {
            panic!("{msg:?}")
        };
        assert_eq!((msg.dest.as_str(), msg.body.stream_id), ("n3", stream_id));
        assert!(env.provider.lock_streams().is_empty());
    });
}

#[test]
fn test_maelstrom_replication_rpc_provider_handle_ack_delivers_to_stream() {
    run(|env| async move {
        let client = env.open("n3").await;

        env.provider.handle_ack(
            client.stream_id,
            Ack {
                offset: 4,
                ..Ack::default()
            },
        );

        let ack = client.recv().await.unwrap().unwrap();
        assert_eq!(ack.offset, 4);
    });
}

#[test]
fn test_maelstrom_replication_rpc_provider_handle_ack_ignores_unknown_stream() {
    run(|env| async move {
        env.provider.handle_ack(99, Ack::default());
        env.provider.handle_stream_error(99);

        assert!(env.buffer.lines().is_empty());
    });
}

#[test]
fn test_maelstrom_replication_rpc_provider_handle_stream_error_fails_stream() {
    run(|env| async move {
        let client = env.open("n3").await;

        env.provider.handle_stream_error(client.stream_id);

        let status = client.recv().await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        assert_eq!(status.message(), "replicate stream reset by peer");
        assert_eq!(client.recv().await.unwrap_err().code(), Code::Cancelled);
    });
}

#[test]
fn test_maelstrom_replication_rpc_provider_truncate_forwards_to_follower() {
    run(|env| async move {
        let rpc = env.provider.for_core(&env.runtime);
        let request = pb::TruncateRequest {
            term: 3,
            ..pb::TruncateRequest::default()
        };
        let provider = Arc::clone(&env.provider);
        let answer = move |line: String| {
            let (msg_type, msg, proto) = parse_request(&line).unwrap();
            assert_eq!(msg_type, MsgType::TruncateRequest);
            let Parsed::Oxia(msg) = msg else {
                panic!("{msg:?}")
            };
            assert_eq!(msg.dest, "n3");
            let Some(OxiaProto::TruncateRequest(request)) = proto else {
                panic!("{proto:?}")
            };
            assert_eq!(request.term, 3);
            let head = EntryId {
                term: 3,
                offset: 9,
                ..EntryId::default()
            };
            let response = TruncateResponse {
                head_entry_id: head.into(),
                ..TruncateResponse::default()
            };
            assert!(provider.handle_response(
                msg.body.base.msg_id,
                Ok(OxiaProto::TruncateResponse(response))
            ));
        };

        let response = answered(
            &env.runtime,
            env.buffer.clone(),
            rpc.truncate("n3", &request),
            answer,
        )
        .await;

        assert_eq!(response.unwrap().head_entry_id.offset, 9);
        assert!(env.provider.lock_requests().is_empty());
        rpc.close().await;
    });
}

#[test]
fn test_maelstrom_replication_rpc_provider_truncate_returns_follower_error() {
    run(|env| async move {
        let rpc = env.provider.for_core(&env.runtime);
        let provider = Arc::clone(&env.provider);
        let answer = move |line: String| {
            let msg_id = serde_json::from_str::<Value>(&line).unwrap()["body"]["msg_id"].as_i64();
            assert!(provider.handle_response(msg_id.unwrap(), Err("invalid term".to_owned())));
        };

        let response = answered(
            &env.runtime,
            env.buffer.clone(),
            rpc.truncate("n3", &pb::TruncateRequest::default()),
            answer,
        )
        .await;

        let status = response.unwrap_err();
        assert_eq!(
            (status.code(), status.message()),
            (Code::Unknown, "invalid term")
        );
    });
}

#[test]
fn test_maelstrom_replication_rpc_provider_truncate_fails_on_an_unexpected_answer() {
    run(|env| async move {
        let rpc = env.provider.for_core(&env.runtime);
        let provider = Arc::clone(&env.provider);
        let answer = move |line: String| {
            let msg_id = serde_json::from_str::<Value>(&line).unwrap()["body"]["msg_id"].as_i64();
            let ack = OxiaProto::Ack(Ack::default());
            assert!(provider.handle_response(msg_id.unwrap(), Ok(ack)));
        };

        let response = answered(
            &env.runtime,
            env.buffer.clone(),
            rpc.truncate("n3", &pb::TruncateRequest::default()),
            answer,
        )
        .await;

        assert_eq!(response.unwrap_err().code(), Code::Internal);
    });
}

#[test]
fn test_maelstrom_replication_rpc_provider_send_snapshot_is_not_implemented() {
    run(|env| async move {
        let rpc = env.provider.for_core(&env.runtime);

        let status = rpc
            .send_snapshot("n3", "default", 0, 1, &[])
            .await
            .unwrap_err();

        assert_eq!(status.code(), Code::Unimplemented);
    });
}

#[test]
fn test_maelstrom_replication_rpc_provider_rpc_request_fails_on_closed_stdout() {
    run_with(Closed, |env| async move {
        let error = env
            .provider
            .rpc_request(
                &env.runtime,
                "n3",
                MsgType::TruncateRequest,
                &TruncateRequest::default(),
            )
            .await
            .unwrap_err();

        assert!(error.starts_with("failed to write the message"), "{error}");
        assert!(env.provider.lock_requests().is_empty());
    });
}

#[test]
fn test_maelstrom_replication_rpc_provider_rpc_request_times_out_without_response() {
    run(|env| async move {
        let error = env
            .provider
            .rpc_request(
                &env.runtime,
                "n3",
                MsgType::TruncateRequest,
                &TruncateRequest::default(),
            )
            .await
            .unwrap_err();

        assert_eq!(error, "timed out");
        // The answer that comes late is still one to a call of the node's
        assert!(env.provider.handle_response(1, Err(String::new())));
        assert!(env.provider.lock_requests().is_empty());
        let line: Value = serde_json::from_str(&env.buffer.lines()[0]).unwrap();
        assert_eq!(line["dest"], json!("n3"));
    });
}

#[test]
fn test_maelstrom_replicate_client_send_sends_the_appends_in_sequence() {
    run(|env| async move {
        let client = env.open("n3").await;
        let append = |offset| pb::Append {
            term: 2,
            entry: pb::LogEntry {
                term: 2,
                offset,
                ..pb::LogEntry::default()
            }
            .into(),
            ..pb::Append::default()
        };

        client.send(&append(5)).await.unwrap();
        client.send(&append(6)).await.unwrap();

        for (seq, line) in (0..).zip(env.buffer.lines()) {
            let (msg_type, msg, proto) = parse_request(&line).unwrap();
            assert_eq!(msg_type, MsgType::Append);
            let Parsed::OxiaStream(msg) = msg else {
                panic!("{msg:?}")
            };
            assert_eq!((msg.src.as_str(), msg.dest.as_str()), ("n2", "n3"));
            assert_eq!((msg.body.stream_id, msg.body.seq), (client.stream_id, seq));
            let Some(OxiaProto::Append(sent)) = proto else {
                panic!("{proto:?}")
            };
            assert_eq!(sent.entry.offset, seq + 5);
        }
    });
}

#[test]
fn test_maelstrom_replicate_client_send_fails_on_closed_stdout() {
    run_with(Closed, |env| async move {
        let client = env.open("n3").await;

        let status = client.send(&pb::Append::default()).await.unwrap_err();

        assert_eq!(status.code(), Code::Unavailable);
        assert_eq!(client.next_seq.get(), 0);
    });
}

struct Env<W: io::Write> {
    runtime: Runtime,
    buffer: Buffer,
    provider: Arc<ReplicationRpcProvider<W>>,
}

impl<W: io::Write + Send + 'static> Env<W> {
    async fn open(&self, follower: &str) -> MaelstromReplicateClient<W> {
        let rpc = self.provider.for_core(&self.runtime);
        rpc.get_replicate_stream(follower, "default", 0, 1, &[])
            .await
            .unwrap()
    }
}

fn run<F: Future<Output = ()>>(test: impl FnOnce(Rc<Env<Buffer>>) -> F) {
    let buffer = Buffer::default();
    run_env(buffer.clone(), buffer, test);
}

fn run_with<W: io::Write + Send + 'static, F: Future<Output = ()>>(
    writer: W,
    test: impl FnOnce(Rc<Env<W>>) -> F,
) {
    run_env(writer, Buffer::default(), test);
}

fn run_env<W: io::Write + Send + 'static, F: Future<Output = ()>>(
    writer: W,
    buffer: Buffer,
    test: impl FnOnce(Rc<Env<W>>) -> F,
) {
    oxia_rt::Runtime::block_on_compio(|runtime| async move {
        let provider = ReplicationRpcProvider::new(Arc::new(Output::new("n2", writer)));
        test(Rc::new(Env {
            runtime,
            buffer,
            provider,
        }))
        .await;
    })
    .expect("compio starts");
}

/// Runs `answer` once `buffer` has a line, beside `call`.
async fn answered<A>(
    runtime: &Runtime,
    buffer: Buffer,
    call: impl Future<Output = A>,
    answer: impl FnOnce(String) + 'static,
) -> A {
    let answering = runtime.spawn({
        let runtime = runtime.clone();
        async move {
            while buffer.lines().is_empty() {
                runtime.sleep(Duration::from_millis(1)).await;
            }
            answer(buffer.lines().remove(0));
        }
    });
    let response = call.await;
    answering.await;
    response
}
