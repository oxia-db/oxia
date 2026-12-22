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

use serde_json::json;

use super::*;
use crate::maelstrom::messages::{MsgType, OxiaProto, Parsed, parse_request};
use crate::proto::replication::NewTermOptions;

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
