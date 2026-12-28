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

use futures_util::StreamExt;
use futures_util::stream::{self, Iter, LocalBoxStream};
use grpc_compio::Code;
use grpc_compio::client::{Channel, Endpoint, Grpc};
use grpc_compio::codec::decode_message;
use grpc_compio::server::{Listener, Server};
#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;
use oxia_rt::spawn;

use super::compat::oxia_client_server::OxiaClientServer as CompatServer;
use super::v1::oxia_client_server::{OxiaClient, OxiaClientServer};
use super::*;
use crate::grpc::health::v1::HealthCheckRequest;
use crate::io::oxia::proto::v1::GetRequest;

type Replies = Iter<std::vec::IntoIter<Result<Bytes, Status>>>;

/// Replies with the name of the method that ran, and the request as it came.
#[derive(Clone)]
struct Echo;

fn single<V>(name: &str, request: Request<OwnedView<V>>) -> Result<Response<Bytes>, Status>
where
    V: MessageView<'static>,
{
    let reply = [name.as_bytes(), request.get_ref().bytes()].concat();
    Ok(Response::new(reply.into()))
}

fn stream<V>(
    name: &'static str,
    request: Request<OwnedView<V>>,
) -> Result<Response<Replies>, Status>
where
    V: MessageView<'static>,
{
    let replies = vec![Ok(Bytes::from(name)), Ok(request.get_ref().bytes().clone())];
    Ok(Response::new(stream::iter(replies)))
}

impl OxiaClient for Echo {
    type GetShardAssignmentsStream = Replies;
    type WriteStreamStream = LocalBoxStream<'static, Result<Bytes, Status>>;
    type ReadStream = Replies;
    type ListStream = Replies;
    type RangeScanStream = Replies;
    type GetSequenceUpdatesStream = Replies;
    type GetNotificationsStream = Replies;

    async fn get_shard_assignments(
        &self,
        request: Request<RequestView<ShardAssignmentsRequest>>,
    ) -> Result<Response<Replies>, Status> {
        stream("GetShardAssignments", request)
    }

    async fn write(&self, request: Request<WriteRequest>) -> Result<Response<Bytes>, Status> {
        let reply = [&b"Write"[..], &request.get_ref().encode_to_vec()].concat();
        Ok(Response::new(reply.into()))
    }

    async fn write_stream(
        &self,
        request: Request<Streaming<WriteRequest>>,
    ) -> Result<Response<Self::WriteStreamStream>, Status> {
        let replies = request.into_inner();
        let replies = replies.map(|write| write.map(|write| write.encode_to_bytes()));
        Ok(Response::new(replies.boxed_local()))
    }

    async fn read(
        &self,
        request: Request<RequestView<ReadRequest>>,
    ) -> Result<Response<Replies>, Status> {
        stream("Read", request)
    }

    async fn list(
        &self,
        request: Request<RequestView<ListRequest>>,
    ) -> Result<Response<Replies>, Status> {
        stream("List", request)
    }

    async fn range_scan(
        &self,
        request: Request<RequestView<RangeScanRequest>>,
    ) -> Result<Response<Replies>, Status> {
        stream("RangeScan", request)
    }

    async fn get_sequence_updates(
        &self,
        request: Request<RequestView<GetSequenceUpdatesRequest>>,
    ) -> Result<Response<Replies>, Status> {
        stream("GetSequenceUpdates", request)
    }

    async fn get_notifications(
        &self,
        request: Request<RequestView<NotificationsRequest>>,
    ) -> Result<Response<Replies>, Status> {
        stream("GetNotifications", request)
    }

    async fn create_session(
        &self,
        request: Request<RequestView<CreateSessionRequest>>,
    ) -> Result<Response<Bytes>, Status> {
        single("CreateSession", request)
    }

    async fn keep_alive(
        &self,
        request: Request<RequestView<SessionHeartbeat>>,
    ) -> Result<Response<Bytes>, Status> {
        single("KeepAlive", request)
    }

    async fn close_session(
        &self,
        request: Request<RequestView<CloseSessionRequest>>,
    ) -> Result<Response<Bytes>, Status> {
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

/// Runs `test` with a client of a server that serves [`Echo`] under both names.
async fn with_echo(test: impl AsyncFnOnce(Grpc<Channel>)) {
    let socket = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let address = socket.local_addr().unwrap();
    let router = Server::builder()
        .add_service(OxiaClientServer::new(Echo))
        .add_service(CompatServer::new(Echo))
        .listener(Listener::from_std(socket).unwrap());
    let _server = spawn(async move { router.serve().await.unwrap() });
    let endpoint = Endpoint::from_shared(format!("http://{address}")).unwrap();
    test(Grpc::new(endpoint.connect().await.unwrap())).await;
}

/// The methods of `OxiaClient`, under both names of the service: the path, the
/// name and the type of each.
fn client_methods() -> impl Iterator<Item = (&'static str, &'static str, CallType)> {
    METHODS.iter().filter_map(|&(path, call_type)| {
        let (_, name) = path.split_once(".OxiaClient/")?;
        Some((path, name, call_type))
    })
}

/// Each method of `OxiaClient`, under both names of the service, reaches the
/// handler of its name with its request, and the responses pass unchanged. The
/// requests have a field that none of them knows, 100.
#[compio::test]
async fn test_oxia_client_is_served_under_both_names() {
    with_echo(async |client| {
        let long = [&b"\xa2\x06\xa0\x8d\x06"[..], &[0xff; 100_000]].concat();
        let messages = [
            Bytes::new(),
            Bytes::from_static(b"\xa2\x06\x03\xff\x00\xff"),
            Bytes::from(long),
        ];
        let mut served = 0;
        for (path, name, call_type) in client_methods() {
            served += 1;
            if call_type == CallType::BidiStreaming {
                let requests = Request::new(stream::iter(messages.clone()));
                let response = client.streaming(requests, path, BytesCodec).await;
                assert_eq!(collect(response.unwrap()).await, messages, "{path}");
                continue;
            }
            for message in &messages {
                let request = Request::new(message.clone());
                if call_type == CallType::Unary {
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
        assert_eq!(served, 22);
    })
    .await;
}

/// A request that doesn't decode never reaches the handler, whatever the type of
/// the method.
#[compio::test]
async fn test_oxia_client_refuses_a_request_that_does_not_decode() {
    with_echo(async |client| {
        for (path, _, call_type) in client_methods() {
            let garbled = Bytes::from_static(b"\xff");
            let refused = match call_type {
                CallType::Unary => {
                    let answered = client.unary(Request::new(garbled), path, BytesCodec);
                    answered.await.unwrap_err()
                }
                CallType::BidiStreaming => {
                    let requests = Request::new(stream::iter([garbled]));
                    let response = client.streaming(requests, path, BytesCodec).await;
                    response.unwrap().into_inner().message().await.unwrap_err()
                }
                _ => {
                    let request = Request::new(garbled);
                    match client.server_streaming(request, path, BytesCodec).await {
                        Ok(response) => response.into_inner().message().await.unwrap_err(),
                        Err(status) => status,
                    }
                }
            };
            assert_not_decoded(&refused, "unexpected end of buffer");
        }
    })
    .await;
}

/// The error of a request that doesn't decode says why: here as an owned
/// message and as a view, and the name of a service that isn't UTF-8, as in Go.
#[test]
fn test_request_codec_refuses_a_request_that_does_not_decode() {
    let garbled = Bytes::from_static(b"\xff");
    let owned = decode_message(
        &mut RequestCodec::<ShardAssignments>::default(),
        garbled.clone(),
    );
    assert_not_decoded(&owned.unwrap_err(), "unexpected end of buffer");
    let mut codec = RequestCodec::<RequestView<HealthCheckRequest>>::default();
    let view = decode_message(&mut codec, garbled);
    assert_not_decoded(&view.unwrap_err(), "unexpected end of buffer");
    let name = decode_message(&mut codec, Bytes::from_static(b"\x0a\x01\xff"));
    assert_not_decoded(&name.unwrap_err(), "invalid UTF-8 in string field");
}

#[track_caller]
fn assert_not_decoded(status: &Status, reason: &str) {
    assert_eq!(status.code(), Code::Internal, "{status}");
    let message = format!("error decoding the request message: {reason}");
    assert_eq!(status.message(), message);
}

/// A request of the admin service is decoded into a message of its own, as its handlers keep what it has.
#[test]
fn test_admin_request_is_decoded_as_an_owned_message() {
    let request = SplitShardRequest {
        namespace: "default".to_owned(),
        shard: 3,
        split_point: Some(7),
        ..SplitShardRequest::default()
    };
    let mut codec = RequestCodec::<SplitShardRequest>::default();
    let decoded = decode_message(&mut codec, request.encode_to_bytes());
    assert_eq!(decoded.unwrap(), request);
    let garbled = decode_message(&mut codec, Bytes::from_static(b"\xff"));
    assert_not_decoded(&garbled.unwrap_err(), "unexpected end of buffer");
}

/// The view of a request allocates no more with its buffer than without it, as
/// a handler decoded it from the bytes of the wire.
#[cfg(not(target_env = "msvc"))]
#[test]
fn test_request_view_allocates_as_the_view_alone() {
    let read = ReadRequest {
        shard: Some(1),
        gets: vec![GetRequest::default(); 3],
        ..ReadRequest::default()
    };
    let heartbeat = SessionHeartbeat {
        shard: 1,
        session_id: 2,
        ..SessionHeartbeat::default()
    };
    assert!(allocated_by_view(&read) > 0);
    assert_eq!(allocated_by_view(&heartbeat), 0);
}

/// What the view of `message` allocates, with its buffer as without it.
#[cfg(not(target_env = "msvc"))]
fn allocated_by_view<M: HasMessageView + 'static>(message: &M) -> u64 {
    let message = message.encode_to_bytes();
    let (alone, view) = allocated_bytes(|| M::decode_view(&message));
    assert!(view.is_ok());
    let owned = message.clone();
    let (with_buffer, view) = allocated_bytes(|| RequestView::<M>::from_wire(owned));
    assert!(view.is_ok());
    assert_eq!(with_buffer, alone);
    alone
}

#[test]
fn test_find_call_type() {
    for (path, call_type) in [
        ("/io.oxia.proto.v1.OxiaClient/Write", CallType::Unary),
        (
            "/io.streamnative.oxia.proto.OxiaClient/WriteStream",
            CallType::BidiStreaming,
        ),
        ("/io.oxia.proto.v1.OxiaAdmin/SplitShard", CallType::Unary),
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
