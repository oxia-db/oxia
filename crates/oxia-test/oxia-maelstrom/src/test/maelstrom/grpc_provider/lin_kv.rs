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

use serde_json::{Value, json};

use crate::maelstrom::grpc_provider::grpc_provider::WRITE_STREAM;
use crate::maelstrom::grpc_provider::tests::*;
use crate::maelstrom::messages::tests::{Closed, capture_logs};
use crate::proto::io::oxia::proto::v1::Status as PbStatus;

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
        let calls = env.fake.calls.borrow();
        let (method, metadata) = &calls[0];
        assert_eq!(method, WRITE_STREAM);
        assert_eq!(metadata.get("shard-id").unwrap(), "0");
        assert_eq!(metadata.get("namespace").unwrap(), "default");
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
        env.fake.no_response.set(true);
        env.provider.serve_read(&read_message(1)).await;
        env.provider.serve_write(&write_message(1, 2)).await;
        env.fake.no_response.set(false);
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
        assert_eq!(texts[5], "rpc error: code = Internal desc = no response");
        assert_eq!(texts[6], "rpc error: code = Unavailable desc = down");
        assert_eq!(texts[7], "rpc error: code = Unavailable desc = down");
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
