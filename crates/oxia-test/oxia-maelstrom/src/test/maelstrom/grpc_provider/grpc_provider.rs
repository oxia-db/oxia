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
use std::time::Duration;

use crate::maelstrom::grpc_provider::GrpcProvider;
use crate::maelstrom::grpc_provider::tests::*;
use crate::maelstrom::messages::tests::{Buffer, Closed, capture_logs};
use crate::maelstrom::messages::{MsgType, OxiaProto};
use crate::maelstrom::messages::{Parsed, parse_request};
use crate::proto::replication::NewTermResponse;
use crate::proto::replication::{
    AddFollowerRequest, BecomeLeaderRequest, DeleteShardRequest, GetStatusRequest, NewTermRequest,
    TruncateRequest,
};

#[compio::test]
async fn test_maelstrom_grpc_provider_handle_oxia_request_replies_with_response() {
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
    })
    .await;
}

#[compio::test]
async fn test_maelstrom_grpc_provider_handle_oxia_request_carries_the_messages() {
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
    })
    .await;
}

#[compio::test]
async fn test_maelstrom_grpc_provider_handle_oxia_request_replies_with_error() {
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
    })
    .await;
}

#[compio::test]
async fn test_maelstrom_grpc_provider_handle_oxia_request_replies_error_on_unknown_type() {
    run(|env| async move {
        let proto = OxiaProto::NewTermResponse(NewTermResponse::default());

        env.provider
            .handle_oxia_request(&oxia_request("n1", "term-resp", 3), Some(proto))
            .await;

        let error = error_of(&env.output.lines()[0]);
        assert_eq!(error.body.text, "unknown request type term-resp");
        assert!(env.fake.calls.borrow().is_empty());
    })
    .await;
}

#[compio::test]
async fn test_maelstrom_grpc_provider_handle_oxia_request_fails_on_an_unreachable_server() {
    run(|env| async move {
        let provider = GrpcProvider::new(
            CancellationToken::new(),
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
    })
    .await;
}

#[compio::test]
async fn test_maelstrom_grpc_provider_handle_oxia_request_fails_on_an_undecodable_response() {
    run(|env| async move {
        env.fake.garbage.set(true);
        let proto = OxiaProto::NewTermRequest(NewTermRequest::default());

        env.provider
            .handle_oxia_request(&oxia_request("n1", "term-req", 3), Some(proto))
            .await;

        assert_eq!(error_of(&env.output.lines()[0]).body.code, 1000);
    })
    .await;
}

#[compio::test]
async fn test_maelstrom_grpc_provider_send_response_logs_write_failure() {
    let logs = capture_logs(async {
        run_with(Closed, |env| async move {
            env.provider
                .handle_oxia_request(&oxia_request("n1", "health", 9), None)
                .await;
        })
        .await;
    })
    .await;

    assert!(logs.contains("Failed to send the error"), "{logs}");
}

/// The close returns once the calls in the background have ended, although the data server never
/// answers them.
#[compio::test]
async fn test_maelstrom_grpc_provider_close_ends_the_calls() {
    // It takes the connections, and reads nothing
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = silent.local_addr().unwrap().to_string();
    let output = Arc::new(Output::new("n2", Buffer::default()));
    let ctx = CancellationToken::new();
    let provider = GrpcProvider::new(ctx, output, &address, &address, "maelstrom");
    let calling = Rc::clone(&provider);
    provider.spawn(async move {
        let proto = OxiaProto::NewTermRequest(NewTermRequest::default());
        let request = oxia_request("n1", "term-req", 3);
        calling.handle_oxia_request(&request, Some(proto)).await;
    });
    provider.handle_oxia_stream_request(&append_message("n3", 5, 0), entry_append(0));
    oxia_rt::sleep(Duration::from_millis(20)).await;
    assert_eq!(Rc::strong_count(&provider), 3);

    let closed = oxia_rt::timeout(Duration::from_secs(5), provider.close()).await;

    closed.expect("the close doesn't wait for the data server");
    assert_eq!(Rc::strong_count(&provider), 1);
}
