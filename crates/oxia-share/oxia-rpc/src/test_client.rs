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
//! A client of the tests of a server: grpc-compio's channel to a port of
//! 127.0.0.1, whose calls the tests see as they are on the wire.

use std::rc::Rc;
use std::time::Duration;

use buffa::Message;
use bytes::Bytes;
use grpc_compio::CancellationHandle;
use grpc_compio::client::{Channel, ClientStream, Endpoint, GrpcService};
use grpc_compio::metadata::MetadataMap;
use http::{HeaderMap, HeaderName, HeaderValue};
use oxia_error::Status;
use oxia_proto::google::rpc::ErrorInfo;
use oxia_rt::Runtime;
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};

/// A client of a server, over TCP: grpc-compio's channel to a port of
/// 127.0.0.1, whose calls carry the authority `a:1`.
#[derive(Clone)]
pub struct Client {
    runtime: Runtime,
    channel: Channel,
    port: u16,
}
impl Client {
    /// A client of the same server, whose calls carry `authority`.
    pub fn with_authority(&self, authority: &str) -> Client {
        Client {
            channel: endpoint(self.port, authority).connect_lazy(),
            ..self.clone()
        }
    }

    /// A client of the same server, whose streams take `window` bytes of
    /// their responses until the test reads them: a client that is slow to
    /// read.
    pub fn with_window(&self, window: u32) -> Client {
        let endpoint = endpoint(self.port, "a:1").initial_stream_window_size(window);
        Client {
            channel: endpoint.connect_lazy(),
            ..self.clone()
        }
    }
}

/// A client of the server on `port` of 127.0.0.1.
pub fn client_of(runtime: &Runtime, port: u16) -> Client {
    Client {
        runtime: runtime.clone(),
        channel: endpoint(port, "a:1").connect_lazy(),
        port,
    }
}

/// The endpoint of `port` of 127.0.0.1, whose calls carry `authority`, with
/// the windows of HTTP/2 of Oxia's clients, as grpc-go's: 65,535 bytes.
fn endpoint(port: u16, authority: &str) -> Endpoint {
    let endpoint = Endpoint::from_shared(format!("http://127.0.0.1:{port}")).unwrap();
    endpoint
        .authority(authority.parse().unwrap())
        .initial_stream_window_size(65_535)
        .initial_connection_window_size(65_535)
}

/// The response of a call: its stream, or the status that it failed to open
/// with.
pub struct Response(Result<Rc<ClientStream>, grpc_compio::Status>);

impl Response {
    /// The next response message, or None once the call has ended.
    pub async fn next(&self) -> Option<Bytes> {
        let stream = self.0.as_ref().ok()?;
        stream.message().await.ok().flatten()
    }

    /// The code of the status that the call ends with, after the messages
    /// that the test hasn't taken.
    pub async fn end(self) -> String {
        answer(self).await.1.0
    }
}

/// The request of a call, whose messages a task sends in order.
pub struct Sending {
    runtime: Runtime,
    messages: UnboundedSender<Option<Bytes>>,
    cancel: Option<CancellationHandle>,
    stream: Option<Rc<ClientStream>>,
}

impl Sending {
    /// Sends the messages of `body`, each after its prefix of 5 bytes, as they
    /// go on the wire, and ends the request after them when `end`. The
    /// messages are uncompressed: grpc-compio compresses none.
    pub fn send_data(&mut self, body: Bytes, end: bool) -> Result<(), Ended> {
        let mut body = &body[..];
        while !body.is_empty() {
            assert_eq!(body[0], 0, "a compressed message");
            let len = u32::from_be_bytes(body[1..5].try_into().unwrap()) as usize;
            let message = Bytes::copy_from_slice(&body[5..5 + len]);
            self.messages.send(Some(message)).map_err(|_| Ended)?;
            body = &body[5 + len..];
        }
        if end {
            self.messages.send(None).map_err(|_| Ended)?;
        }
        Ok(())
    }

    /// Cancels the call, as the cancel of grpc-go's context does: the server
    /// sees the client reset it with `CANCEL`.
    pub fn cancel(&mut self) {
        if let Some(cancel) = self.cancel.take() {
            cancel.cancel();
        }
        // grpc-compio resets the call once a task polls it
        if let Some(stream) = self.stream.clone() {
            let reset = async move { drop(stream.message().await) };
            self.runtime.spawn(reset).detach();
        }
    }
}

/// Starts a call to `path` with the headers `fields`, and sends the request
/// `messages`, which end the request.
pub async fn start(
    client: &Client,
    path: &str,
    fields: &[(&str, &str)],
    messages: &[&[u8]],
) -> (Response, Sending) {
    let (response, mut send) = start_open(client, path, fields).await;
    send.send_data(framed(messages), true).unwrap();
    (response, send)
}

/// The `messages`, each with its prefix, as they go in the body of a request.
pub fn framed(messages: &[&[u8]]) -> Bytes {
    let mut body = Vec::new();
    for message in messages {
        let len = u32::try_from(message.len()).unwrap();
        body.push(0);
        body.extend_from_slice(&len.to_be_bytes());
        body.extend_from_slice(message);
    }
    Bytes::from(body)
}

/// Starts a call to `path` with the headers `fields`, and leaves its request
/// open. A field `grpc-timeout`, in seconds (`5S`), is the call's deadline.
pub async fn start_open(
    client: &Client,
    path: &str,
    fields: &[(&str, &str)],
) -> (Response, Sending) {
    let mut headers = HeaderMap::new();
    let mut timeout = None;
    for &(name, value) in fields {
        if name == "grpc-timeout" {
            let seconds = value.strip_suffix('S').unwrap().parse().unwrap();
            timeout = Some(Duration::from_secs(seconds));
            continue;
        }
        let name = HeaderName::from_bytes(name.as_bytes()).unwrap();
        headers.append(name, HeaderValue::from_str(value).unwrap());
    }
    let mut request = grpc_compio::Request::new(());
    *request.metadata_mut() = MetadataMap::from_headers(headers);
    if let Some(timeout) = timeout {
        request.set_timeout(timeout);
    }
    let cancel = request.cancellation_handle();
    let opened = client.channel.call(path, request, usize::MAX).await;
    let (messages, mut queued) = unbounded_channel::<Option<Bytes>>();
    let opened = opened.map(Rc::new);
    if let Ok(stream) = &opened {
        let stream = Rc::clone(stream);
        let sending = async move {
            while let Some(message) = queued.recv().await {
                match message {
                    Some(message) => {
                        if stream.send_message(message).await.is_err() {
                            return;
                        }
                    }
                    None => return stream.close_send(),
                }
            }
        };
        client.runtime.spawn(sending).detach();
    }
    let send = Sending {
        runtime: client.runtime.clone(),
        messages,
        cancel: Some(cancel),
        stream: opened.as_ref().ok().map(Rc::clone),
    };
    (Response(opened), send)
}

/// What a call answered: its response messages, and the code, the message
/// and the details of its status, with the details decoded.
pub type Answer = (Vec<Bytes>, (String, String, Option<Details>));

/// The code and the message of a `google.rpc.Status`, and the type and the
/// `ErrorInfo` of each of its details: the metadata of an `ErrorInfo` is a
/// map, whose entries the details carry in any order.
type Details = (i32, String, Vec<(String, ErrorInfo)>);

/// The answer of a call, once it ends.
pub async fn answer(response: Response) -> Answer {
    let stream = match response.0 {
        Ok(stream) => stream,
        Err(status) => return (Vec::new(), status_of(&status)),
    };
    let mut messages = Vec::new();
    loop {
        match stream.message().await {
            Ok(Some(message)) => messages.push(message),
            Ok(None) => return (messages, ("0".to_owned(), String::new(), None)),
            Err(status) => return (messages, status_of(&status)),
        }
    }
}

/// The answer of a call that sends `messages`, and ends with `status`.
pub fn expected(messages: &[&[u8]], status: &Status) -> Answer {
    let messages = messages
        .iter()
        .map(|message| Bytes::copy_from_slice(message))
        .collect();
    (messages, status_of(&status.clone().into_compio()))
}

/// The code, the message and the details of `status`.
fn status_of(status: &grpc_compio::Status) -> (String, String, Option<Details>) {
    let code = (status.code() as i32).to_string();
    let details = (!status.details().is_empty()).then(|| decode_details(status.details()));
    (code, status.message().to_owned(), details)
}

/// The details of a status, from the `google.rpc.Status` that carries them.
fn decode_details(bytes: &[u8]) -> Details {
    let status = oxia_proto::google::rpc::Status::decode_from_slice(bytes).unwrap();
    let infos = status
        .details
        .iter()
        .map(|detail| {
            let info = ErrorInfo::decode_from_slice(&detail.value).unwrap();
            (detail.type_url.clone(), info)
        })
        .collect();
    (status.code, status.message, infos)
}

/// The call has ended: it takes no more messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ended;
