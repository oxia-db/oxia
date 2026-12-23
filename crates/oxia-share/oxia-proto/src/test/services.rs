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

use std::net::{Ipv4Addr, TcpListener};

use futures_util::stream::{self, Iter};
use grpc_compio::client::{Endpoint, Grpc};
use grpc_compio::server::{Listener, Server};
use oxia_rt::Runtime;

use super::compat::oxia_client_server::OxiaClientServer as CompatServer;
use super::v1::oxia_client_server::{OxiaClient, OxiaClientServer};
use super::*;

type Replies = Iter<std::vec::IntoIter<Result<Bytes, Status>>>;

/// Replies with the name of the method that ran, and the request as it came.
#[derive(Clone)]
struct Echo;

fn single(name: &str, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
    let reply = [name.as_bytes(), &request.into_inner()].concat();
    Ok(Response::new(reply.into()))
}

fn stream(name: &'static str, request: Request<Bytes>) -> Result<Response<Replies>, Status> {
    let replies = vec![Ok(Bytes::from(name)), Ok(request.into_inner())];
    Ok(Response::new(stream::iter(replies)))
}

impl OxiaClient for Echo {
    type GetShardAssignmentsStream = Replies;
    type WriteStreamStream = Streaming<Bytes>;
    type ReadStream = Replies;
    type ListStream = Replies;
    type RangeScanStream = Replies;
    type GetSequenceUpdatesStream = Replies;
    type GetNotificationsStream = Replies;

    async fn get_shard_assignments(
        &self,
        request: Request<Bytes>,
    ) -> Result<Response<Replies>, Status> {
        stream("GetShardAssignments", request)
    }

    async fn write(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        single("Write", request)
    }

    async fn write_stream(
        &self,
        request: Request<Streaming<Bytes>>,
    ) -> Result<Response<Streaming<Bytes>>, Status> {
        Ok(Response::new(request.into_inner()))
    }

    async fn read(&self, request: Request<Bytes>) -> Result<Response<Replies>, Status> {
        stream("Read", request)
    }

    async fn list(&self, request: Request<Bytes>) -> Result<Response<Replies>, Status> {
        stream("List", request)
    }

    async fn range_scan(&self, request: Request<Bytes>) -> Result<Response<Replies>, Status> {
        stream("RangeScan", request)
    }

    async fn get_sequence_updates(
        &self,
        request: Request<Bytes>,
    ) -> Result<Response<Replies>, Status> {
        stream("GetSequenceUpdates", request)
    }

    async fn get_notifications(
        &self,
        request: Request<Bytes>,
    ) -> Result<Response<Replies>, Status> {
        stream("GetNotifications", request)
    }

    async fn create_session(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        single("CreateSession", request)
    }

    async fn keep_alive(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        single("KeepAlive", request)
    }

    async fn close_session(&self, request: Request<Bytes>) -> Result<Response<Bytes>, Status> {
        single("CloseSession", request)
    }
}

async fn collect(response: Response<Streaming<Bytes>>) -> Vec<Bytes> {
    let mut replies = response.into_inner();
    let mut messages = Vec::new();
    while let Some(message) = replies.message().await.unwrap() {
        messages.push(message);
    }
    messages
}

/// Each method of `OxiaClient`, under both names of the service, reaches the
/// handler of its name, and the messages pass unchanged both ways: none of
/// these is a protobuf message, but the empty one.
#[test]
fn test_oxia_client_serves_bytes_under_both_names() {
    let served = Runtime::block_on_compio(|runtime| async move {
        let socket = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let address = socket.local_addr().unwrap();
        let router = Server::builder()
            .add_service(OxiaClientServer::new(Echo))
            .add_service(CompatServer::new(Echo))
            .listener(Listener::from_std(socket).unwrap());
        let _server = runtime.spawn(async move { router.serve().await.unwrap() });
        let endpoint = Endpoint::from_shared(format!("http://{address}")).unwrap();
        let client = Grpc::new(endpoint.connect().await.unwrap());
        let messages = [
            Bytes::new(),
            Bytes::from_static(b"\xff\x00\xff"),
            Bytes::from(vec![0xff; 100_000]),
        ];

        let mut served = 0;
        for (path, call_type) in METHODS {
            let Some((_, name)) = path.split_once(".OxiaClient/") else {
                continue;
            };
            served += 1;
            if *call_type == CallType::BidiStreaming {
                let requests = Request::new(stream::iter(messages.clone()));
                let response = client.streaming(requests, path, BytesCodec).await;
                assert_eq!(collect(response.unwrap()).await, messages, "{path}");
                continue;
            }
            for message in &messages {
                let request = Request::new(message.clone());
                if *call_type == CallType::Unary {
                    let response = client.unary(request, path, BytesCodec).await.unwrap();
                    let expected = [name.as_bytes(), message].concat();
                    assert_eq!(response.into_inner(), expected, "{path}");
                } else {
                    let response = client.server_streaming(request, path, BytesCodec).await;
                    let expected = [Bytes::from(name), message.clone()];
                    assert_eq!(collect(response.unwrap()).await, expected, "{path}");
                }
            }
        }
        served
    });
    assert_eq!(served.unwrap(), 22);
}

#[test]
fn test_find_call_type() {
    for (path, call_type) in [
        ("/io.oxia.proto.v1.OxiaClient/Write", CallType::Unary),
        (
            "/io.streamnative.oxia.proto.OxiaClient/WriteStream",
            CallType::BidiStreaming,
        ),
        ("/replication.OxiaCoordination/NewTerm", CallType::Unary),
        (
            "/replication.OxiaLogReplication/SendSnapshot",
            CallType::ClientStreaming,
        ),
        ("/grpc.health.v1.Health/Watch", CallType::ServerStreaming),
    ] {
        assert_eq!(find_call_type(path), Some(call_type), "{path}");
    }
    for path in [
        "",
        "/",
        "io.oxia.proto.v1.OxiaClient/Write",
        "/io.oxia.proto.v1.OxiaClient/write",
        "/io.oxia.proto.v1.OxiaClient/Unknown",
        "/io.oxia.proto.OxiaClient/Write",
    ] {
        assert_eq!(find_call_type(path), None, "{path}");
    }
}
