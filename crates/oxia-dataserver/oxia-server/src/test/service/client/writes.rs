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

use std::pin::pin;
use std::time::Duration;

use buffa::Message;
use oxia_db::tests::{poll_now, put, puts};
use oxia_error::{Code, ProtocolError};
use oxia_proto::io::oxia::proto::v1::{
    DeleteRangeRequest, DeleteRequest, Status as PbStatus, WriteRequest, WriteResponse,
};
use oxia_shard::Shard;
use oxia_shard::tests::simulate;

use super::fixtures::{Calls, fence, lead, message, serve};

#[test]
fn test_public_rpc_server_write() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new(&env);

        let request = puts(vec![put("a", "v")]);
        let request = WriteRequest {
            deletes: vec![DeleteRequest {
                key: b"b".to_vec(),
                ..DeleteRequest::default()
            }],
            delete_ranges: vec![DeleteRangeRequest {
                start_inclusive: b"c".to_vec(),
                end_exclusive: b"d".to_vec(),
                ..DeleteRangeRequest::default()
            }],
            ..request
        };
        let (responses, status) = calls.call(&led, "Write", &request).await;
        assert_eq!(status.code(), Code::Ok, "{}", status.message());
        let response = WriteResponse::decode_from_slice(&responses[0]).unwrap();
        assert_eq!(response.puts[0].status, PbStatus::OK);

        // A write that the leader fails
        fence(&led).await;
        let (_, status) = calls.call(&led, "Write", &request).await;
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NodeIsNotLeader)
        );
        led.close().await.unwrap();
    });
}

/// The shard has a write as soon as its call runs, and goes on with it if the client goes away.
#[test]
fn test_public_rpc_server_write_goes_on_without_its_client() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new(&env);
        let request = message(&puts(vec![put("a", "v")]));
        let (_caller, end) = calls.open(&led, "Write", Some(request));
        {
            let mut served = pin!(serve(end));
            assert!(poll_now(served.as_mut()).is_pending());
        }
        let applied = async {
            while led.applied_offset().await < 0 {
                oxia_rt::sleep(Duration::from_millis(1)).await;
            }
        };
        let applied = oxia_rt::timeout(Duration::from_secs(10), applied).await;
        applied.expect("the write went with its client");
        led.close().await.unwrap();
    });
}

#[test]
fn test_write_rejects_key_that_is_not_valid_utf8() {
    simulate(async |env| {
        let led = lead(&env, &[]).await;
        let calls = Calls::new(&env);
        let invalid = b"\xff\xffoxia/term".to_vec();
        let requests = [
            puts(vec![put(&invalid, "v")]),
            WriteRequest {
                deletes: vec![DeleteRequest {
                    key: invalid.clone(),
                    ..DeleteRequest::default()
                }],
                ..WriteRequest::default()
            },
            WriteRequest {
                delete_ranges: vec![DeleteRangeRequest {
                    start_inclusive: b"a".to_vec(),
                    end_exclusive: invalid.clone(),
                    ..DeleteRangeRequest::default()
                }],
                ..WriteRequest::default()
            },
        ];
        for request in requests {
            let (_, status) = calls.call(&led, "Write", &request).await;
            assert_eq!(status.code(), Code::InvalidArgument, "{}", status.message());
        }
        led.close().await.unwrap();
    });
}
