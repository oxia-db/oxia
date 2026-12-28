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
use std::time::Duration;

use buffa::Message as _;
use oxia_async::CancellationToken;
use oxia_ds_shard::transport::{ReplicateClient, ReplicateStreamProvider};
use oxia_error::Code;
use oxia_proto::replication as pb;
use oxia_rpc::tests::TestServer;
use oxia_rt::spawn;
use serde_json::{Value, json};

use super::*;
use crate::maelstrom::grpc_provider::tests::FakeDataServer;
use crate::maelstrom::messages::parse_request;
use crate::maelstrom::messages::tests::{Buffer, Closed};

#[compio::test]
async fn test_dispatcher_apply_shard_assignments_skips_stale_assignments() {
    run("n2", |env| async move {
        env.deliver(&assignments(1, 12, "n3")).unwrap();
        env.deliver(&assignments(1, 10, "n4")).unwrap();
        assert_eq!(*env.dispatcher.current_leader.borrow(), "n3");

        env.deliver(&assignments(2, 3, "n4")).unwrap();
        assert_eq!(*env.dispatcher.current_leader.borrow(), "n4");

        env.deliver(&assignments(2, 4, "")).unwrap();
        assert_eq!(*env.dispatcher.current_leader.borrow(), "n4");

        let acks: Vec<Value> = env
            .lines()
            .iter()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let acked: Vec<_> = acks
            .iter()
            .map(|ack| {
                (
                    ack["body"]["type"].clone(),
                    ack["body"]["stream_id"].clone(),
                    ack["body"]["in_reply_to"].clone(),
                    ack["dest"].clone(),
                )
            })
            .collect();
        assert_eq!(
            acked,
            [
                (json!("shards-ack"), json!(1), json!(12), json!("n1")),
                (json!("shards-ack"), json!(1), json!(10), json!("n1")),
                (json!("shards-ack"), json!(2), json!(3), json!("n1")),
                (json!("shards-ack"), json!(2), json!(4), json!("n1")),
            ]
        );
    })
    .await;
}

#[compio::test]
async fn test_dispatcher_received_message_fails_when_the_ack_of_the_assignments_cant_be_sent() {
    run_with(Closed, "n2", |env| async move {
        let error = env.deliver(&assignments(1, 12, "n3")).unwrap_err();

        assert!(
            error.to_string().starts_with("failed to write the message"),
            "{error}"
        );
    })
    .await;
}

#[compio::test]
async fn test_dispatcher_proxy_to_leader_replies_to_client() {
    run("n2", |env| async move {
        env.dispatcher.current_leader.replace("n3".to_owned());
        let cases = [
            (
                r#"{"src":"c1","dest":"n2","body":{"type":"write","msg_id":7,"key":1,"value":2}}"#,
                r#"{"src":"n3","dest":"n2","body":{"type":"write_ok","in_reply_to":ID}}"#,
            ),
            (
                r#"{"src":"c1","dest":"n2","body":{"type":"read","msg_id":8,"key":1}}"#,
                r#"{"src":"n3","dest":"n2","body":{"type":"read_ok","in_reply_to":ID,"value":2}}"#,
            ),
        ];
        for (request, reply) in cases {
            let request_id =
                serde_json::from_str::<Value>(request).unwrap()["body"]["msg_id"].clone();
            env.deliver(request).unwrap();
            let forwarded: Value = serde_json::from_str(&env.lines().pop().unwrap()).unwrap();
            assert_eq!(
                (forwarded["src"].as_str(), forwarded["dest"].as_str()),
                (Some("n2"), Some("n3"))
            );

            env.deliver(&reply.replace("ID", &forwarded["body"]["msg_id"].to_string()))
                .unwrap();
            let replied: Value = serde_json::from_str(&env.lines().pop().unwrap()).unwrap();
            assert_eq!(replied["dest"], json!("c1"));
            assert_eq!(replied["body"]["in_reply_to"], request_id);
            assert!(env.dispatcher.proxied_requests.borrow().is_empty());
        }
    })
    .await;
}

#[compio::test]
async fn test_dispatcher_received_message_fails_when_a_request_cant_reach_the_leader() {
    run_with(Closed, "n2", |env| async move {
        env.dispatcher.current_leader.replace("n3".to_owned());
        for request in ["write", "read", "cas"] {
            let line = json!({"src": "c1", "dest": "n2", "body": {"type": request, "msg_id": 1, "key": 1}});

            let error = env.deliver(&line.to_string()).unwrap_err();

            assert!(
                error.to_string().starts_with("failed to write the message"),
                "{error}"
            );
        }
    })
    .await;
}

#[compio::test]
async fn test_dispatcher_received_message_fails_when_an_answer_cant_reach_the_client() {
    run_with(Closed, "n2", |env| async move {
        for (proxy_msg_id, response) in [
            (1, r#""type":"write_ok""#),
            (2, r#""type":"read_ok","value":1"#),
        ] {
            let request = ProxiedRequest {
                msg_id: 7,
                origin: "c1".to_owned(),
            };
            env.dispatcher
                .proxied_requests
                .borrow_mut()
                .insert(proxy_msg_id, request);
            let line = format!(
                r#"{{"src":"n3","dest":"n2","body":{{{response},"in_reply_to":{proxy_msg_id}}}}}"#
            );

            let error = env.deliver(&line).unwrap_err();

            assert!(
                error.to_string().starts_with("failed to write the message"),
                "{error}"
            );
        }
    })
    .await;
}
#[compio::test]
async fn test_dispatcher_received_message_serves_oxia_requests() {
    run("n2", |env| async move {
        env.deliver(r#"{"src":"n1","dest":"n2","body":{"type":"health","msg_id":5,"m":{}}}"#)
            .unwrap();

        let line = env.wait_for_lines(1).await.pop().unwrap();
        let (msg_type, msg, proto) = parse_request(&line).unwrap();
        assert_eq!(msg_type, MsgType::HealthCheckOk);
        let Parsed::Oxia(msg) = msg else {
            panic!("{msg:?}")
        };
        assert_eq!(
            (msg.dest.as_str(), msg.body.base.in_reply_to),
            ("n1", Some(5))
        );
        let Some(OxiaProto::HealthCheckOk(process)) = proto else {
            panic!("{proto:?}")
        };
        assert_eq!(process.value, i64::from(std::process::id()));
    })
    .await;
}

#[compio::test]
async fn test_dispatcher_received_message_routes_replicate_streams() {
    run("n2", |follower| async move {
        let leader_output = Buffer::default();
        let leader = new_dispatcher(leader_output.clone(), "n1", "127.0.0.1:1");
        let replication_provider = leader.replication_provider.for_core();
        let client = replication_provider
            .get_replicate_stream("n2", "default", 0, 1, &[])
            .await
            .unwrap();

        let append = pb::Append {
            term: 1,
            entry: pb::LogEntry {
                term: 1,
                offset: 0,
                ..pb::LogEntry::default()
            }
            .into(),
            ..pb::Append::default()
        };
        client.send(append.encode_to_bytes()).await.unwrap();
        follower.deliver(&leader_output.lines()[0]).unwrap();
        let ack_line = follower.wait_for_lines(1).await.pop().unwrap();
        assert_eq!(follower.fake.appends.borrow().len(), 1);

        deliver(&leader, &ack_line).unwrap();
        assert_eq!(client.recv().await.unwrap().unwrap().offset, 0);

        let stream_error = ack_line.replace(r#""type":"ack""#, r#""type":"stream-error""#);
        deliver(&leader, &stream_error).unwrap();
        assert_eq!(client.recv().await.unwrap_err().code(), Code::Unavailable);

        drop(client);
        follower
            .deliver(&leader_output.lines().pop().unwrap())
            .unwrap();
        let lines = follower.wait_for_lines(2).await;
        let (msg_type, _, _) = parse_request(&lines[1]).unwrap();
        assert_eq!(msg_type, MsgType::StreamError);
    })
    .await;
}

#[compio::test]
async fn test_dispatcher_received_message_fails_on_shard_assignments_ack_on_data_server() {
    run("n2", |env| async move {
        let error = env
            .deliver(r#"{"src":"n2","dest":"n3","body":{"type":"shards-ack","msg_id":2,"in_reply_to":1,"stream_id":1}}"#)
            .unwrap_err();

        assert_eq!(error.to_string(), "unexpected shards-ack on a data server");
    })
    .await;
}

#[compio::test]
async fn test_dispatcher_on_oxia_stream_request_message_fails_on_unknown_type() {
    run("n2", |env| async move {
        let error = env
            .dispatcher
            .received_message(MsgType::Init, Parsed::OxiaStream(Message::default()), None)
            .unwrap_err();

        assert_eq!(error.to_string(), "unknown message type init");
    })
    .await;
}

#[compio::test]
async fn test_dispatcher_received_message_rejects_client_requests_without_leader() {
    run("n2", |env| async move {
        for (msg_id, request) in [(1, "write"), (2, "read"), (3, "cas")].into_iter() {
            let line = json!({"src": "c1", "dest": "n2", "body": {"type": request, "msg_id": msg_id, "key": 1, "value": 2, "from": 2, "to": 3}});
            env.deliver(&line.to_string()).unwrap();

            let error: Value = serde_json::from_str(&env.lines().pop().unwrap()).unwrap();
            assert_eq!(error["dest"], json!("c1"));
            assert_eq!(error["body"]["code"], json!(11));
            assert_eq!(error["body"]["in_reply_to"], json!(msg_id));
        }
    })
    .await;
}

#[compio::test]
async fn test_dispatcher_received_message_serves_client_requests_as_leader() {
    run("n2", |env| async move {
        env.dispatcher.current_leader.replace("n2".to_owned());

        env.deliver(
            r#"{"src":"c1","dest":"n2","body":{"type":"write","msg_id":7,"key":1,"value":2}}"#,
        )
        .unwrap();
        env.deliver(
            r#"{"src":"c1","dest":"n2","body":{"type":"cas","msg_id":8,"key":1,"from":2,"to":3}}"#,
        )
        .unwrap();
        env.deliver(r#"{"src":"c1","dest":"n2","body":{"type":"read","msg_id":9,"key":1}}"#)
            .unwrap();

        let types: Vec<_> = env
            .wait_for_lines(3)
            .await
            .iter()
            .map(|line| serde_json::from_str::<Value>(line).unwrap()["body"]["type"].clone())
            .collect();
        assert_eq!(types.len(), 3);
        assert!(types.contains(&json!("write_ok")), "{types:?}");
        assert_eq!(env.fake.records.borrow().len(), 1);
    })
    .await;
}

#[compio::test]
async fn test_dispatcher_received_message_proxies_client_requests_to_leader() {
    let cases = [
        (
            json!({"type": "write", "key": 1, "value": 2}),
            json!({"type": "write_ok"}),
        ),
        (
            json!({"type": "cas", "key": 1, "from": 2, "to": 3}),
            json!({"type": "cas_ok"}),
        ),
        (
            json!({"type": "read", "key": 1}),
            json!({"type": "read_ok", "value": 7}),
        ),
        (
            json!({"type": "cas", "key": 1, "from": 2, "to": 3}),
            json!({"type": "error", "code": 22, "text": "precondition-failed"}),
        ),
    ];
    for (mut request, mut response) in cases {
        run("n2", |env| async move {
            env.dispatcher.current_leader.replace("n3".to_owned());
            request["msg_id"] = json!(17);
            env.deliver(&json!({"src": "c1", "dest": "n2", "body": request}).to_string())
                .unwrap();
            let proxied: Value = serde_json::from_str(&env.lines().pop().unwrap()).unwrap();
            assert_eq!(proxied["dest"], json!("n3"));
            assert_eq!(proxied["body"]["type"], request["type"]);

            response["in_reply_to"] = proxied["body"]["msg_id"].clone();
            env.deliver(&json!({"src": "n3", "dest": "n2", "body": response}).to_string())
                .unwrap();
            let replied: Value = serde_json::from_str(&env.lines().pop().unwrap()).unwrap();
            assert_eq!(replied["dest"], json!("c1"));
            assert_eq!(replied["body"]["type"], response["type"]);
            assert_eq!(replied["body"]["in_reply_to"], json!(17));
            for field in ["value", "code", "text"] {
                assert_eq!(replied["body"].get(field), response.get(field), "{field}");
            }
        })
        .await;
    }
}

#[compio::test]
async fn test_dispatcher_received_message_ignores_answers_to_no_proxied_request() {
    run("n2", |env| async move {
        for response in [
            r#""type":"write_ok""#,
            r#""type":"read_ok","value":1"#,
            r#""type":"error","code":1,"text":"t""#,
        ] {
            env.deliver(&format!(
                r#"{{"src":"n3","dest":"n2","body":{{{response},"in_reply_to":44}}}}"#
            ))
            .unwrap();
        }

        assert!(env.lines().is_empty());
    })
    .await;
}

#[compio::test]
async fn test_dispatcher_received_message_answers_calls_of_the_leaders() {
    run("n2", |env| async move {
        let provider = Arc::clone(&env.dispatcher.replication_provider);
        let call = spawn(async move {
            provider
                .rpc_request("n3", MsgType::TruncateRequest, &json!({}))
                .await
        });
        let msg_id = serde_json::from_str::<Value>(&env.wait_for_lines(1).await[0]).unwrap()["body"]["msg_id"].clone();

        env.deliver(&json!({"src": "n3", "dest": "n2", "body": {"type": "truncate-resp", "in_reply_to": msg_id, "m": {}}}).to_string()).unwrap();
        assert!(matches!(
            call.await.unwrap(),
            Ok(OxiaProto::TruncateResponse(_))
        ));

        let provider = Arc::clone(&env.dispatcher.replication_provider);
        let call = spawn(async move {
            provider
                .rpc_request("n3", MsgType::TruncateRequest, &json!({}))
                .await
        });
        let msg_id = serde_json::from_str::<Value>(&env.wait_for_lines(2).await[1]).unwrap()["body"]["msg_id"].clone();
        env.deliver(&json!({"src": "n3", "dest": "n2", "body": {"type": "error", "in_reply_to": msg_id, "code": 1000, "text": "invalid term"}}).to_string()).unwrap();
        assert_eq!(call.await.unwrap(), Err("invalid term".to_owned()));
        assert_eq!(env.lines().len(), 2);
    })
    .await;
}

#[compio::test]
async fn test_dispatcher_received_message_fails_on_unknown_type() {
    run("n2", |env| async move {
        let error = env
            .deliver(r#"{"src":"c1","dest":"n2","body":{"type":"unknown","msg_id":1}}"#)
            .unwrap_err();

        assert_eq!(error.to_string(), "unknown message type unknown");
    })
    .await;
}

#[compio::test]
async fn test_dispatcher_received_message_fails_on_invalid_response_id() {
    run("n2", |env| async move {
        let error = env
            .deliver(r#"{"src":"n2","body":{"type":"health-ok","in_reply_to":99,"m":"0"}}"#)
            .unwrap_err();

        assert_eq!(error.to_string(), "invalid response id 99");
    })
    .await;
}

struct Env<W: io::Write> {
    buffer: Buffer,
    dispatcher: Dispatcher<W>,
    fake: Rc<FakeDataServer>,
}

impl<W: io::Write + Send + 'static> Env<W> {
    fn deliver(&self, line: &str) -> Result<(), DispatchError> {
        deliver(&self.dispatcher, line)
    }

    fn lines(&self) -> Vec<String> {
        self.buffer.lines()
    }

    async fn wait_for_lines(&self, count: usize) -> Vec<String> {
        for _ in 0..500 {
            if self.buffer.lines().len() >= count {
                break;
            }
            oxia_rt::sleep(Duration::from_millis(10)).await;
        }
        let lines = self.buffer.lines();
        assert_eq!(lines.len(), count, "{lines:?}");
        lines
    }
}

fn deliver<W: io::Write + Send + 'static>(
    dispatcher: &Dispatcher<W>,
    line: &str,
) -> Result<(), DispatchError> {
    let (msg_type, msg, proto) = parse_request(line).unwrap();
    dispatcher.received_message(msg_type, msg, proto)
}

fn new_dispatcher<W: io::Write + Send + 'static>(
    writer: W,
    node: &str,
    address: &str,
) -> Dispatcher<W> {
    let output = Arc::new(Output::new(node, writer));
    let grpc_provider = GrpcProvider::new(
        CancellationToken::new(),
        Arc::clone(&output),
        address,
        address,
        "maelstrom",
    );
    let replication_provider = MaelstromReplicationProvider::new(Arc::clone(&output));
    Dispatcher::new(output, grpc_provider, replication_provider)
}

fn assignments(stream_id: i64, msg_id: i64, leader: &str) -> String {
    let assignments =
        json!({"namespaces": {"default": {"assignments": [{"shard": "0", "leader": leader}]}}});
    json!({"src": "n1", "dest": "n2", "body": {"type": "shards", "msg_id": msg_id, "stream_id": stream_id, "m": assignments}}).to_string()
}

async fn run<F: Future<Output = ()>>(node: &str, test: impl FnOnce(Rc<Env<Buffer>>) -> F) {
    let buffer = Buffer::default();
    run_env(buffer.clone(), buffer, node, test).await;
}

async fn run_with<W: io::Write + Send + 'static, F: Future<Output = ()>>(
    writer: W,
    node: &str,
    test: impl FnOnce(Rc<Env<W>>) -> F,
) {
    run_env(writer, Buffer::default(), node, test).await;
}

async fn run_env<W: io::Write + Send + 'static, F: Future<Output = ()>>(
    writer: W,
    buffer: Buffer,
    node: &str,
    test: impl FnOnce(Rc<Env<W>>) -> F,
) {
    let fake = Rc::new(FakeDataServer::default());
    let server = TestServer::start(Rc::clone(&fake)).await;
    let address = format!("127.0.0.1:{}", server.port());
    let dispatcher = new_dispatcher(writer, node, &address);
    test(Rc::new(Env {
        buffer,
        dispatcher,
        fake,
    }))
    .await;
    server.close().await;
}
