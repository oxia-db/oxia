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

use std::collections::HashMap;
use std::io;
use std::sync::{Arc, Mutex};

use serde_json::json;

use super::*;
use crate::proto::replication::NewTermOptions;

#[test]
fn test_send_response_fails_on_unserializable_message() {
    let output = Output::new("n2", Buffer::default());
    let unserializable = HashMap::from([((1, 2), 3)]);
    let error = output.send_response(&unserializable).unwrap_err();
    assert!(
        error.to_string().starts_with("failed to serialize json"),
        "{error}"
    );
}

#[test]
fn test_send_response_fails_on_closed_stdout() {
    let output = Output::new("n2", Closed);
    let error = output
        .send_response(&Message::<EmptyResponse>::default())
        .unwrap_err();
    assert!(
        error.to_string().starts_with("failed to write the message"),
        "{error}"
    );
}

#[test]
fn test_send_error_replies_with_generic_code() {
    let buffer = Buffer::default();
    let output = Output::new("n2", buffer.clone());

    output.send_error(7, "c1", &"write failed");

    let (msg_type, msg, proto) = parse_request(&buffer.lines()[0]).unwrap();
    assert_eq!(msg_type, MsgType::Error);
    assert_eq!(proto, None);
    let Parsed::Error(res) = msg else {
        panic!("{msg:?}")
    };
    assert_eq!(res.src, "n2");
    assert_eq!(res.dest, "c1");
    assert_eq!(res.body.base.in_reply_to, Some(7));
    assert_eq!(res.body.code, 1000);
    assert_eq!(res.body.text, "write failed");
}

#[test]
fn test_send_error_with_code_logs_write_failure() {
    let output = Output::new("n2", Closed);

    let logs = capture_logs(|| output.send_error_with_code(7, "c1", 11, "temporarily-unavailable"));

    assert!(logs.contains("Failed to send the error"), "{logs}");
}

#[test]
fn test_send_stream_error_logs_write_failure() {
    let output = Output::new("n2", Closed);

    let logs = capture_logs(|| output.send_stream_error("n3", 9));

    assert!(logs.contains("Failed to send the stream error"), "{logs}");
}

#[test]
fn test_parse_request_fails_on_malformed_message() {
    let cases = [
        ("not json", "not json", "failed to unmarshal"),
        (
            "invalid client request",
            r#"{"src":"c1","body":{"type":"write","msg_id":1,"key":"k"}}"#,
            "failed to unmarshal the write message",
        ),
        (
            "invalid stream message",
            r#"{"src":"n1","body":{"type":"ack","stream_id":"s","m":{}}}"#,
            "failed to unmarshal the ack message",
        ),
        (
            "invalid stream proto",
            r#"{"src":"n1","body":{"type":"ack","stream_id":1,"m":{"offset":"x"}}}"#,
            "failed to unmarshal the proto json of the ack message",
        ),
        (
            "invalid proto",
            r#"{"src":"n2","body":{"type":"term-resp","in_reply_to":1,"m":{"commitOffset":true}}}"#,
            "failed to unmarshal the proto json of the term-resp message",
        ),
    ];
    for (name, line, want) in cases {
        let error = parse_request(line).unwrap_err();
        assert!(error.to_string().starts_with(want), "{name}: {error}");
    }
}

#[test]
fn test_parse_request_reads_the_protojson_of_go() {
    let line = r#"{"id":3,"src":"n1","dest":"n2","body":{"type":"term-req","msg_id":5,"in_reply_to":null,"m":{"namespace":"default","shard":"0","term":"2","options":{"enableNotifications":true,"keySorting":"HIERARCHICAL"}}}}"#;

    let (msg_type, msg, proto) = parse_request(line).unwrap();

    assert_eq!(msg_type, MsgType::NewTermRequest);
    let Parsed::Oxia(msg) = msg else {
        panic!("{msg:?}")
    };
    assert_eq!(
        (msg.id, msg.src.as_str(), msg.dest.as_str()),
        (3, "n1", "n2")
    );
    assert_eq!(msg.body.base.msg_id, 5);
    let Some(OxiaProto::NewTermRequest(request)) = proto else {
        panic!("{proto:?}")
    };
    assert_eq!(request.namespace, "default");
    assert_eq!(request.term, 2);
    let options: &NewTermOptions = &request.options;
    assert!(options.enable_notifications);
}

#[test]
fn test_parse_request_reads_each_type() {
    let oxia = |msg_type: &str, m: Value| json!({"src": "n1", "dest": "n2", "body": {"type": msg_type, "msg_id": 1, "m": m}});
    let stream = |msg_type: &str, m: Value| json!({"src": "n1", "dest": "n2", "body": {"type": msg_type, "msg_id": 1, "stream_id": 4, "seq": 2, "m": m}});
    let cases = [
        (
            json!({"body": {"type": "init", "node_id": "n2", "node_ids": ["n1", "n2"]}}),
            "init",
            "Init",
            "",
        ),
        (
            json!({"body": {"type": "write", "key": 1, "value": 2}}),
            "write",
            "Write",
            "",
        ),
        (
            json!({"body": {"type": "read", "key": 1}}),
            "read",
            "Read",
            "",
        ),
        (
            json!({"body": {"type": "cas", "key": 1, "from": 2, "to": 3}}),
            "cas",
            "Cas",
            "",
        ),
        (
            json!({"body": {"type": "write_ok", "in_reply_to": 1}}),
            "write_ok",
            "Base",
            "",
        ),
        (
            json!({"body": {"type": "cas_ok", "in_reply_to": 1}}),
            "cas_ok",
            "Base",
            "",
        ),
        (
            json!({"body": {"type": "read_ok", "value": 4}}),
            "read_ok",
            "ReadOk",
            "",
        ),
        (
            json!({"body": {"type": "error", "code": 20, "text": "t"}}),
            "error",
            "Error",
            "",
        ),
        (json!({"body": {"type": "echo"}}), "echo", "Base", ""),
        (json!({}), "", "Base", ""),
        (oxia("health", Value::Null), "health", "Oxia", ""),
        (
            oxia("health-ok", json!("42")),
            "health-ok",
            "Oxia",
            "HealthCheckOk",
        ),
        (
            oxia("term-req", json!({})),
            "term-req",
            "Oxia",
            "NewTermRequest",
        ),
        (
            oxia("term-resp", json!({})),
            "term-resp",
            "Oxia",
            "NewTermResponse",
        ),
        (
            oxia("truncate-req", json!({})),
            "truncate-req",
            "Oxia",
            "TruncateRequest",
        ),
        (
            oxia("truncate-resp", json!({})),
            "truncate-resp",
            "Oxia",
            "TruncateResponse",
        ),
        (
            oxia("leader-req", json!({})),
            "leader-req",
            "Oxia",
            "BecomeLeaderRequest",
        ),
        (
            oxia("leader-resp", json!({})),
            "leader-resp",
            "Oxia",
            "BecomeLeaderResponse",
        ),
        (
            oxia("add-follower-req", json!({})),
            "add-follower-req",
            "Oxia",
            "AddFollowerRequest",
        ),
        (
            oxia("add-follower-resp", json!({})),
            "add-follower-resp",
            "Oxia",
            "AddFollowerResponse",
        ),
        (
            oxia("get-status", json!({})),
            "get-status",
            "Oxia",
            "GetStatusRequest",
        ),
        (
            oxia("status", json!({})),
            "status",
            "Oxia",
            "GetStatusResponse",
        ),
        (
            oxia("delete-shard-req", json!({})),
            "delete-shard-req",
            "Oxia",
            "DeleteShardRequest",
        ),
        (
            oxia("delete-shard-resp", json!({})),
            "delete-shard-resp",
            "Oxia",
            "DeleteShardResponse",
        ),
        (
            stream("add-entry", json!({"term": "1"})),
            "add-entry",
            "OxiaStream",
            "Append",
        ),
        (
            stream("ack", json!({"offset": "3"})),
            "ack",
            "OxiaStream",
            "Ack",
        ),
        (
            stream("stream-error", Value::Null),
            "stream-error",
            "OxiaStream",
            "",
        ),
        (
            stream("shards", json!({})),
            "shards",
            "OxiaStream",
            "ShardAssignments",
        ),
        (
            stream("shards-ack", Value::Null),
            "shards-ack",
            "OxiaStream",
            "",
        ),
    ];
    for (line, want_type, want_msg, want_proto) in cases {
        let (msg_type, msg, proto) = parse_request(&line.to_string()).unwrap();
        assert_eq!(msg_type.to_string(), want_type);
        let msg = format!("{msg:?}");
        assert!(
            msg.starts_with(&format!("{want_msg}(")),
            "{want_type}: {msg}"
        );
        let proto = proto.map(|proto| format!("{proto:?}")).unwrap_or_default();
        assert!(proto.starts_with(want_proto), "{want_type}: {proto}");
    }
}

#[test]
fn test_parse_request_keeps_the_fields_of_a_stream() {
    let line = json!({"id": 9, "src": "n2", "dest": "n3", "body": {"type": "add-entry", "msg_id": 8, "stream_id": 4, "seq": 2, "m": {"term": "1", "commitOffset": "5"}}});

    let (_, msg, proto) = parse_request(&line.to_string()).unwrap();

    let Parsed::OxiaStream(msg) = msg else {
        panic!("{msg:?}")
    };
    assert_eq!(
        (msg.id, msg.src.as_str(), msg.dest.as_str()),
        (9, "n2", "n3")
    );
    assert_eq!(
        (msg.body.base.msg_id, msg.body.stream_id, msg.body.seq),
        (8, 4, 2)
    );
    let Some(OxiaProto::Append(append)) = proto else {
        panic!("{proto:?}")
    };
    assert_eq!((append.term, append.commit_offset), (1, 5));
}

#[test]
fn test_parse_request_fails_on_a_stream_without_its_message() {
    let line = json!({"body": {"type": "add-entry", "stream_id": 1}});

    let error = parse_request(&line.to_string()).unwrap_err();

    assert!(
        error
            .to_string()
            .starts_with("failed to unmarshal the proto json of the add-entry message"),
        "{error}"
    );
}

#[test]
fn test_msg_type_kinds() {
    let requests = [
        "term-req",
        "truncate-req",
        "leader-req",
        "add-follower-req",
        "health",
        "get-status",
        "delete-shard-req",
    ];
    let responses = [
        "term-resp",
        "truncate-resp",
        "leader-resp",
        "add-follower-resp",
        "health-ok",
        "status",
        "delete-shard-resp",
    ];
    let streams = ["add-entry", "ack", "stream-error", "shards", "shards-ack"];
    let others = [
        "init", "error", "write", "write_ok", "read", "read_ok", "cas", "cas_ok", "echo",
    ];
    let kinds = |name: &str| {
        let msg_type: MsgType = serde_json::from_value(json!(name)).unwrap();
        assert_eq!(msg_type.to_string(), name);
        (
            msg_type.is_oxia_request(),
            msg_type.is_oxia_response(),
            msg_type.is_oxia_stream_request(),
        )
    };
    for name in requests {
        assert_eq!(kinds(name), (true, false, false), "{name}");
    }
    for name in responses {
        assert_eq!(kinds(name), (false, true, false), "{name}");
    }
    for name in streams {
        assert_eq!(kinds(name), (false, false, true), "{name}");
    }
    for name in others {
        assert_eq!(kinds(name), (false, false, false), "{name}");
    }
}

#[test]
fn test_output_writes_a_line_per_message_with_the_next_id() {
    let buffer = Buffer::default();
    let output = Output::new("n2", buffer.clone());

    output.send_stream_error("n3", 9);
    output.send_shard_assignments_ack("n1", 4, 6).unwrap();
    output.send_error_with_code(7, "c1", 11, "temporarily-unavailable");

    assert_eq!(output.this_node(), "n2");
    assert_eq!(
        buffer.lines(),
        [
            r#"{"id":0,"src":"n2","dest":"n3","body":{"type":"stream-error","msg_id":1,"in_reply_to":null,"m":null,"stream_id":9}}"#,
            r#"{"id":0,"src":"n2","dest":"n1","body":{"type":"shards-ack","msg_id":2,"in_reply_to":6,"m":null,"stream_id":4}}"#,
            r#"{"id":0,"src":"n2","dest":"c1","body":{"type":"error","msg_id":3,"in_reply_to":7,"code":11,"text":"temporarily-unavailable"}}"#,
        ]
    );
    assert_eq!(output.next_msg_id(), 4);
}

#[test]
fn test_output_writes_the_seq_of_an_append() {
    let buffer = Buffer::default();
    let output = Output::new("n2", buffer.clone());
    let append = Message {
        id: 0,
        src: "n2".to_owned(),
        dest: "n3".to_owned(),
        body: OxiaStreamMessage {
            base: BaseMessageBody {
                msg_type: MsgType::Append,
                msg_id: 1,
                in_reply_to: None,
            },
            oxia_msg: json!({}),
            stream_id: 4,
            seq: 2,
        },
    };

    output.send_response(&append).unwrap();

    let (_, msg, _) = parse_request(&buffer.lines()[0]).unwrap();
    assert_eq!(msg, Parsed::OxiaStream(append));
}

#[derive(Debug, Default, Clone)]
pub(crate) struct Buffer(Arc<Mutex<Vec<u8>>>);

impl Buffer {
    pub(crate) fn lines(&self) -> Vec<String> {
        let text = String::from_utf8(self.0.lock().unwrap().clone()).unwrap();
        text.lines().map(str::to_owned).collect()
    }
}

impl io::Write for Buffer {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) struct Closed;

impl io::Write for Closed {
    fn write(&mut self, _: &[u8]) -> io::Result<usize> {
        Err(io::ErrorKind::BrokenPipe.into())
    }

    fn flush(&mut self) -> io::Result<()> {
        Err(io::ErrorKind::BrokenPipe.into())
    }
}

pub(crate) fn capture_logs(run: impl FnOnce()) -> String {
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let logs = Buffer::default();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .finish();
    tracing::subscriber::with_default(subscriber, run);
    logs.lines().join("\n")
}
