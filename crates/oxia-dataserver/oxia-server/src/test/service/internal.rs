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

use bytes::Bytes;
use oxia_error::{Code, Status};
use oxia_rpc::client::{Client, ClientStream};

use crate::route::tests::fixtures::{
    AUTHORITY, ID, Port, REPLICATE, SEND_SNAPSHOT, Start, TRUNCATE, TestServer, headers,
    with_server,
};

/// Each handler refuses a message that isn't its own, and a stream without its
/// headers, on the slot that accepts it.
#[test]
fn test_internal_services_serve_each_method() {
    with_server(Start::Serving, async |server| {
        for accepting in [0, 1] {
            let client = internal(server, accepting);
            let refused = call(&client, TRUNCATE, b"\xff".to_vec()).await;
            let refused = refused.unwrap_err();
            assert_eq!(refused.code(), Code::Internal, "{refused}");
            let undecoded = "error decoding the request message";
            assert!(refused.message().starts_with(undecoded), "{refused}");
            for path in [REPLICATE, SEND_SNAPSHOT] {
                let stream = open(&client, path, &[ID]).await;
                let refused = stream.message().await.unwrap_err();
                assert_eq!(refused.code(), Code::Unknown, "{path}: {refused}");
                let message = "Request must include 'shard-id' metadata field";
                assert_eq!(refused.message(), message, "{path}");
            }
        }
    });
}

/// A call of another instance is refused for that, even when its message doesn't
/// decode, which Go refuses it for first.
#[test]
fn test_internal_services_check_the_instance_before_the_message() {
    with_server(Start::Serving, async |server| {
        let other = ("instance-id", "cluster-b");
        for (fields, code) in [
            (&[other][..], Code::PermissionDenied),
            (&[], Code::Unauthenticated),
            (&[ID], Code::Internal),
        ] {
            let refused = server.call(0, TRUNCATE, fields, b"\xff").await;
            assert_eq!(refused.unwrap_err(), code, "{fields:?}");
        }
    });
}

/// A client of the internal port, on the data slot `accepting`.
fn internal(server: &TestServer, accepting: usize) -> Client {
    server.client(accepting, Port::Internal, AUTHORITY)
}

async fn call(client: &Client, path: &str, message: Vec<u8>) -> Result<Bytes, Status> {
    let answered = client.invoke(path, message.into(), headers(&[ID]), None);
    answered.await
}

async fn open(client: &Client, path: &str, fields: &[(&'static str, &str)]) -> ClientStream {
    let opened = client.open(path, headers(fields), None);
    opened.await.unwrap()
}
