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

use serde_json::json;

use crate::maelstrom::messages::tests::{Buffer, Closed, capture_logs};
use crate::maelstrom::messages::{
    BaseMessageBody, EmptyResponse, Message, MsgType, Output, OxiaStreamMessage, Parsed,
    parse_request,
};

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

#[compio::test]
async fn test_send_error_with_code_logs_write_failure() {
    let output = Output::new("n2", Closed);

    let logs =
        capture_logs(async { output.send_error_with_code(7, "c1", 11, "temporarily-unavailable") })
            .await;

    assert!(logs.contains("Failed to send the error"), "{logs}");
}

#[compio::test]
async fn test_send_stream_error_logs_write_failure() {
    let output = Output::new("n2", Closed);

    let logs = capture_logs(async { output.send_stream_error("n3", 9) }).await;

    assert!(logs.contains("Failed to send the stream error"), "{logs}");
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
