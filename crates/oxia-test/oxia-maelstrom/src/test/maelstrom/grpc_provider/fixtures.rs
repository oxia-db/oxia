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

use buffa::Message as _;
use oxia_error::Code;
use oxia_rpc::grpc_server::{Call, GrpcServer, Service};
use serde_json::{Value, json};

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::io;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http::HeaderMap;
use oxia_error::Status;
use oxia_rt::Runtime;

use crate::maelstrom::grpc_provider::GrpcProvider;
use crate::maelstrom::grpc_provider::grpc_provider::{NEW_TERM, READ, REPLICATE, WRITE_STREAM};
use crate::maelstrom::messages::tests::Buffer;
use crate::maelstrom::messages::{
    BaseMessageBody, Cas, Message, MsgType, Output, OxiaMessage, OxiaStreamMessage, Read, Write,
};
use crate::maelstrom::messages::{Parsed, parse_request};
use crate::proto::io::oxia::proto::v1::{GetResponse, PutResponse, Version};
use crate::proto::io::oxia::proto::v1::{
    ReadRequest, ReadResponse as PbReadResponse, Status as PbStatus, WriteRequest, WriteResponse,
};
use crate::proto::replication::{Ack, Append, NewTermResponse};
use crate::proto::replication::{EntryId, LogEntry, NewTermRequest};

pub(in crate::maelstrom::grpc_provider) struct Env<W> {
    pub(in crate::maelstrom::grpc_provider) runtime: Runtime,
    pub(in crate::maelstrom::grpc_provider) output: Buffer,
    pub(in crate::maelstrom::grpc_provider) output_arc: Arc<Output<W>>,
    pub(in crate::maelstrom::grpc_provider) provider: Rc<GrpcProvider<W>>,
    pub(in crate::maelstrom::grpc_provider) fake: Rc<FakeDataServer>,
}

pub(in crate::maelstrom::grpc_provider) fn run<F: Future<Output = ()>>(
    test: impl FnOnce(Rc<Env<Buffer>>) -> F,
) {
    let buffer = Buffer::default();
    run_env(buffer.clone(), buffer, test);
}

pub(in crate::maelstrom::grpc_provider) fn run_with<
    W: io::Write + 'static,
    F: Future<Output = ()>,
>(
    writer: W,
    test: impl FnOnce(Rc<Env<W>>) -> F,
) {
    run_env(writer, Buffer::default(), test);
}

pub(in crate::maelstrom::grpc_provider) fn run_env<
    W: io::Write + 'static,
    F: Future<Output = ()>,
>(
    writer: W,
    buffer: Buffer,
    test: impl FnOnce(Rc<Env<W>>) -> F,
) {
    oxia_rt::Runtime::block_on_compio(|runtime| async move {
        let fake = Rc::new(FakeDataServer::default());
        let server = GrpcServer::start(
            &runtime,
            "test",
            "127.0.0.1:0",
            Rc::clone(&fake),
            None,
            None,
        )
        .await
        .unwrap();
        let address = format!("127.0.0.1:{}", server.port());
        let output = Arc::new(Output::new("n2", writer));
        let provider = GrpcProvider::new(
            &runtime,
            Arc::clone(&output),
            &address,
            &address,
            "maelstrom",
        );
        let env = Rc::new(Env {
            runtime,
            output: buffer,
            output_arc: output,
            provider,
            fake,
        });
        test(Rc::clone(&env)).await;
        env.provider.pool.close();
        server.close().await;
    })
    .expect("compio starts");
}

pub(in crate::maelstrom::grpc_provider) async fn wait_for(
    runtime: &Runtime,
    done: impl Fn() -> bool,
) {
    for _ in 0..500 {
        if done() {
            return;
        }
        runtime.sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out");
}

pub(in crate::maelstrom::grpc_provider) fn oxia_request(
    src: &str,
    msg_type: &str,
    msg_id: i64,
) -> Message<OxiaMessage> {
    Message {
        src: src.to_owned(),
        dest: "n2".to_owned(),
        body: OxiaMessage {
            base: BaseMessageBody {
                msg_type: serde_json::from_value(json!(msg_type)).unwrap(),
                msg_id,
                in_reply_to: None,
            },
            oxia_msg: Value::Null,
        },
        ..Message::default()
    }
}

pub(in crate::maelstrom::grpc_provider) fn append_message(
    src: &str,
    stream_id: i64,
    seq: i64,
) -> Message<OxiaStreamMessage> {
    Message {
        src: src.to_owned(),
        dest: "n2".to_owned(),
        body: OxiaStreamMessage {
            base: BaseMessageBody {
                msg_type: MsgType::Append,
                msg_id: seq + 100,
                in_reply_to: None,
            },
            oxia_msg: Value::Null,
            stream_id,
            seq,
        },
        ..Message::default()
    }
}

pub(in crate::maelstrom::grpc_provider) fn entry_append(offset: i64) -> Append {
    Append {
        term: 1,
        entry: LogEntry {
            term: 1,
            offset,
            ..LogEntry::default()
        }
        .into(),
        ..Append::default()
    }
}

pub(in crate::maelstrom::grpc_provider) fn require_stream_error(
    line: &str,
    dest: &str,
    stream_id: i64,
) {
    let (msg_type, msg, _) = parse_request(line).unwrap();
    assert_eq!(msg_type, MsgType::StreamError, "{line}");
    let Parsed::OxiaStream(msg) = msg else {
        panic!("{msg:?}")
    };
    assert_eq!((msg.dest.as_str(), msg.body.stream_id), (dest, stream_id));
}

pub(in crate::maelstrom::grpc_provider) fn error_of(
    line: &str,
) -> Message<crate::maelstrom::messages::ErrorResponse> {
    let (_, msg, _) = parse_request(line).unwrap();
    let Parsed::Error(error) = msg else {
        panic!("{line}")
    };
    error
}

pub(in crate::maelstrom::grpc_provider) fn base(msg_type: MsgType) -> BaseMessageBody {
    BaseMessageBody {
        msg_type,
        msg_id: 7,
        in_reply_to: None,
    }
}

pub(in crate::maelstrom::grpc_provider) fn write_message(key: i64, value: i64) -> Message<Write> {
    client_message(Write {
        base: base(MsgType::Write),
        key,
        value,
    })
}

pub(in crate::maelstrom::grpc_provider) fn read_message(key: i64) -> Message<Read> {
    client_message(Read {
        base: base(MsgType::Read),
        key,
    })
}

pub(in crate::maelstrom::grpc_provider) fn cas_message(
    key: i64,
    from: i64,
    to: i64,
) -> Message<Cas> {
    client_message(Cas {
        base: base(MsgType::Cas),
        key,
        from,
        to,
    })
}

pub(in crate::maelstrom::grpc_provider) fn client_message<B>(body: B) -> Message<B> {
    Message {
        id: 0,
        src: "c1".to_owned(),
        dest: "n2".to_owned(),
        body,
    }
}

#[derive(Debug, Default)]
pub(crate) struct FakeDataServer {
    pub(in crate::maelstrom::grpc_provider) calls: RefCell<Vec<(String, HeaderMap)>>,
    pub(in crate::maelstrom::grpc_provider) new_terms: RefCell<Vec<NewTermRequest>>,
    pub(crate) appends: RefCell<Vec<Append>>,
    pub(crate) records: RefCell<BTreeMap<String, (Vec<u8>, i64)>>,
    pub(in crate::maelstrom::grpc_provider) fail: Cell<bool>,
    pub(in crate::maelstrom::grpc_provider) garbage: Cell<bool>,
    pub(in crate::maelstrom::grpc_provider) end_replicate: Cell<bool>,
    pub(in crate::maelstrom::grpc_provider) conflict: Cell<bool>,
    pub(in crate::maelstrom::grpc_provider) no_response: Cell<bool>,
    pub(in crate::maelstrom::grpc_provider) read_status: Cell<Option<PbStatus>>,
}

impl FakeDataServer {
    async fn serve(&self, call: &mut Call) -> Result<(), Status> {
        let method = call.method().to_owned();
        self.calls
            .borrow_mut()
            .push((method.clone(), call.metadata().clone()));
        if self.fail.get() {
            return Err(Status::new(Code::Unavailable, "down"));
        }
        if method == REPLICATE {
            if self.end_replicate.get() {
                return Ok(());
            }
            while let Some(message) = call.requests.next().await? {
                let append = Append::decode_from_slice(&message).unwrap();
                let ack = Ack {
                    offset: append.entry.offset,
                    ..Ack::default()
                };
                self.appends.borrow_mut().push(append);
                call.responses
                    .send(Bytes::from(ack.encode_to_vec()))
                    .await?;
            }
            return Ok(());
        }
        if method == WRITE_STREAM {
            while let Some(message) = call.requests.next().await? {
                if self.no_response.get() {
                    return Ok(());
                }
                let response = self.write(&WriteRequest::decode_from_slice(&message).unwrap());
                call.responses
                    .send(Bytes::from(response.encode_to_vec()))
                    .await?;
            }
            return Ok(());
        }
        let request = call.requests.single().await?;

        let response = match method.as_str() {
            _ if self.garbage.get() => vec![0xff],
            NEW_TERM => {
                self.new_terms
                    .borrow_mut()
                    .push(NewTermRequest::decode_from_slice(&request).unwrap());
                let head = EntryId {
                    term: 1,
                    offset: 7,
                    ..EntryId::default()
                };
                NewTermResponse {
                    head_entry_id: head.into(),
                    ..NewTermResponse::default()
                }
                .encode_to_vec()
            }
            READ if self.no_response.get() => return Ok(()),
            READ => self
                .read(&ReadRequest::decode_from_slice(&request).unwrap())
                .encode_to_vec(),
            _ => Vec::new(),
        };
        call.responses.send(Bytes::from(response)).await
    }

    fn write(&self, request: &WriteRequest) -> WriteResponse {
        let put = &request.puts[0];
        let mut records = self.records.borrow_mut();
        let current = records.get(&put.key).map(|(_, version)| *version);
        let status = if self.conflict.get()
            || (put.expected_version_id.is_some() && put.expected_version_id != current)
        {
            PbStatus::UNEXPECTED_VERSION_ID
        } else {
            records.insert(
                put.key.clone(),
                (put.value.clone(), current.map_or(0, |version| version + 1)),
            );
            PbStatus::OK
        };
        WriteResponse {
            puts: vec![PutResponse {
                status: status.into(),
                ..PutResponse::default()
            }],
            ..WriteResponse::default()
        }
    }

    fn read(&self, request: &ReadRequest) -> PbReadResponse {
        let records = self.records.borrow();
        let get = match records.get(&request.gets[0].key) {
            _ if self.read_status.get().is_some() => GetResponse {
                status: self.read_status.get().unwrap().into(),
                ..GetResponse::default()
            },
            Some((value, version)) => GetResponse {
                status: PbStatus::OK.into(),
                value: Some(value.clone()),
                version: Version {
                    version_id: *version,
                    ..Version::default()
                }
                .into(),
                ..GetResponse::default()
            },
            None => GetResponse {
                status: PbStatus::KEY_NOT_FOUND.into(),
                ..GetResponse::default()
            },
        };
        PbReadResponse {
            gets: vec![get],
            ..PbReadResponse::default()
        }
    }
}

impl Service for FakeDataServer {
    async fn call(&self, mut call: Call) -> Status {
        match self.serve(&mut call).await {
            Ok(()) => Status::new(Code::Ok, ""),
            Err(status) => status,
        }
    }
}
