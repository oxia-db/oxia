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

use oxia_rt::spawn;
use serde_json::{Value, json};

use super::*;
use crate::maelstrom::messages::tests::{Buffer, Closed};
use crate::maelstrom::messages::{Parsed, parse_request};
use crate::proto::replication::{EntryId, TruncateResponse};

#[compio::test]
async fn test_maelstrom_replication_rpc_provider_get_replicate_stream_notifies_follower_on_close() {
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
    })
    .await;
}

#[compio::test]
async fn test_maelstrom_replication_rpc_provider_handle_ack_delivers_to_stream() {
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
    })
    .await;
}

#[compio::test]
async fn test_maelstrom_replication_rpc_provider_handle_ack_ignores_unknown_stream() {
    run(|env| async move {
        env.provider.handle_ack(99, Ack::default());
        env.provider.handle_stream_error(99);

        assert!(env.buffer.lines().is_empty());
    })
    .await;
}

#[compio::test]
async fn test_maelstrom_replication_rpc_provider_handle_stream_error_fails_stream() {
    run(|env| async move {
        let client = env.open("n3").await;

        env.provider.handle_stream_error(client.stream_id);

        let status = client.recv().await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        assert_eq!(status.message(), "replicate stream reset by peer");
        assert_eq!(client.recv().await.unwrap_err().code(), Code::Cancelled);
    })
    .await;
}

#[compio::test]
async fn test_maelstrom_replication_rpc_provider_truncate_forwards_to_follower() {
    run(|env| async move {
        let core = env.provider.for_core();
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

        let response = answered(env.buffer.clone(), core.truncate("n3", request), answer).await;

        assert_eq!(response.unwrap().head_entry_id.offset, 9);
        assert!(env.provider.lock_requests().is_empty());
        core.close().await;
    })
    .await;
}

#[compio::test]
async fn test_maelstrom_replication_rpc_provider_truncate_returns_follower_error() {
    run(|env| async move {
        let core = env.provider.for_core();
        let provider = Arc::clone(&env.provider);
        let answer = move |line: String| {
            let msg_id = serde_json::from_str::<Value>(&line).unwrap()["body"]["msg_id"].as_i64();
            assert!(provider.handle_response(msg_id.unwrap(), Err("invalid term".to_owned())));
        };

        let response = answered(
            env.buffer.clone(),
            core.truncate("n3", pb::TruncateRequest::default()),
            answer,
        )
        .await;

        let status = response.unwrap_err();
        assert_eq!(
            (status.code(), status.message()),
            (Code::Unknown, "invalid term")
        );
    })
    .await;
}

#[compio::test]
async fn test_maelstrom_replication_rpc_provider_truncate_fails_on_an_unexpected_answer() {
    run(|env| async move {
        let core = env.provider.for_core();
        let provider = Arc::clone(&env.provider);
        let answer = move |line: String| {
            let msg_id = serde_json::from_str::<Value>(&line).unwrap()["body"]["msg_id"].as_i64();
            let ack = OxiaProto::Ack(Ack::default());
            assert!(provider.handle_response(msg_id.unwrap(), Ok(ack)));
        };

        let response = answered(
            env.buffer.clone(),
            core.truncate("n3", pb::TruncateRequest::default()),
            answer,
        )
        .await;

        assert_eq!(response.unwrap_err().code(), Code::Internal);
    })
    .await;
}

#[compio::test]
async fn test_maelstrom_replication_rpc_provider_send_snapshot_is_not_implemented() {
    run(|env| async move {
        let core = env.provider.for_core();

        let status = core
            .send_snapshot("n3", "default", 0, 1, &[])
            .await
            .unwrap_err();

        assert_eq!(status.code(), Code::Unimplemented);
    })
    .await;
}

#[compio::test]
async fn test_maelstrom_replication_rpc_provider_rpc_request_fails_on_closed_stdout() {
    run_with(Closed, |env| async move {
        let error = env
            .provider
            .rpc_request("n3", MsgType::TruncateRequest, &TruncateRequest::default())
            .await
            .unwrap_err();

        assert!(error.starts_with("failed to write the message"), "{error}");
        assert!(env.provider.lock_requests().is_empty());
    })
    .await;
}

#[compio::test]
async fn test_maelstrom_replication_rpc_provider_rpc_request_times_out_without_response() {
    run(|env| async move {
        let error = env
            .provider
            .rpc_request("n3", MsgType::TruncateRequest, &TruncateRequest::default())
            .await
            .unwrap_err();

        assert_eq!(error, "timed out");
        // The answer that comes late is still one to a call of the node's
        assert!(env.provider.handle_response(1, Err(String::new())));
        assert!(env.provider.lock_requests().is_empty());
        let line: Value = serde_json::from_str(&env.buffer.lines()[0]).unwrap();
        assert_eq!(line["dest"], json!("n3"));
    })
    .await;
}

#[compio::test]
async fn test_maelstrom_replicate_client_send_sends_the_appends_in_sequence() {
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

        client.send(append(5).encode_to_bytes()).await.unwrap();
        client.send(append(6).encode_to_bytes()).await.unwrap();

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
    })
    .await;
}

#[compio::test]
async fn test_maelstrom_replicate_client_send_fails_on_closed_stdout() {
    run_with(Closed, |env| async move {
        let client = env.open("n3").await;

        let status = client
            .send(pb::Append::default().encode_to_bytes())
            .await
            .unwrap_err();

        assert_eq!(status.code(), Code::Unavailable);
        assert_eq!(client.next_seq.get(), 0);
    })
    .await;
}

#[compio::test]
async fn test_maelstrom_replicate_client_send_fails_on_bytes_that_are_not_an_append() {
    run(|env| async move {
        let client = env.open("n3").await;

        let status = client
            .send(bytes::Bytes::from_static(&[0xff]))
            .await
            .unwrap_err();

        assert_eq!(status.code(), Code::Internal);
        assert_eq!(client.next_seq.get(), 0);
        assert!(env.buffer.lines().is_empty());
    })
    .await;
}

struct Env<W: io::Write> {
    buffer: Buffer,
    provider: Arc<MaelstromReplicationProvider<W>>,
}

impl<W: io::Write + Send + 'static> Env<W> {
    async fn open(&self, follower: &str) -> MaelstromReplicateClient<W> {
        let provider = self.provider.for_core();
        provider
            .get_replicate_stream(follower, "default", 0, 1, &[])
            .await
            .unwrap()
    }
}

async fn run<F: Future<Output = ()>>(test: impl FnOnce(Rc<Env<Buffer>>) -> F) {
    let buffer = Buffer::default();
    run_env(buffer.clone(), buffer, test).await;
}

async fn run_with<W: io::Write + Send + 'static, F: Future<Output = ()>>(
    writer: W,
    test: impl FnOnce(Rc<Env<W>>) -> F,
) {
    run_env(writer, Buffer::default(), test).await;
}

async fn run_env<W: io::Write + Send + 'static, F: Future<Output = ()>>(
    writer: W,
    buffer: Buffer,
    test: impl FnOnce(Rc<Env<W>>) -> F,
) {
    let provider = MaelstromReplicationProvider::new(Arc::new(Output::new("n2", writer)));
    test(Rc::new(Env { buffer, provider })).await;
}

/// Runs `answer` once `buffer` has a line, beside `call`.
async fn answered<A>(
    buffer: Buffer,
    call: impl Future<Output = A>,
    answer: impl FnOnce(String) + 'static,
) -> A {
    let answering = spawn(async move {
        while buffer.lines().is_empty() {
            oxia_rt::sleep(Duration::from_millis(1)).await;
        }
        answer(buffer.lines().remove(0));
    });
    let response = call.await;
    answering.await.unwrap();
    response
}
