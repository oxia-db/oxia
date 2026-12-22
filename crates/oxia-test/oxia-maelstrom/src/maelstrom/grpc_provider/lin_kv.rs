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

use std::io;

use bytes::Bytes;
use http::{HeaderMap, HeaderValue};
use oxia_config::DEFAULT_NAMESPACE;
use oxia_error::Status;
use oxia_rpc::connection::GenericClientStream;
use oxia_rpc::grpc::{METADATA_NAMESPACE, METADATA_SHARD_ID};
use oxia_rpc::grpcmetrics::RpcType;

use super::grpc_provider::{GrpcProvider, READ, WRITE_STREAM, status_text};
use crate::maelstrom::messages::{
    BaseMessageBody, Cas, Message, MsgType, Read, ReadResponse, Write,
};
use crate::proto::io::oxia::proto::v1::{
    GetRequest, PutRequest, ReadRequest, ReadResponse as PbReadResponse, Status as PbStatus,
    WriteRequest, WriteResponse,
};

#[cfg(test)]
#[path = "../../test/maelstrom/grpc_provider/lin_kv.rs"]
mod tests;

impl<W: io::Write + 'static> GrpcProvider<W> {
    /// Serves the `write` of Maelstrom's `lin-kv` as a put of the key, and
    /// answers it.
    pub async fn serve_write(&self, w: &Message<Write>) {
        let request = write_request(w.body.key, w.body.value, None);
        match self.write(request).await {
            Ok(()) => self.send_ok(&w.src, MsgType::WriteOk, w.body.base.msg_id),
            Err(error) => self.output.send_error(w.body.base.msg_id, &w.src, &error),
        }
    }

    /// Serves the `read` of Maelstrom's `lin-kv` as a get of the key, and
    /// answers it, with the code 20 for a key that doesn't exist.
    pub async fn serve_read(&self, r: &Message<Read>) {
        let (msg_id, src) = (r.body.base.msg_id, r.src.as_str());
        match self.read(r.body.key).await {
            Ok(Some((value, _))) => {
                let response = Message {
                    id: 0,
                    src: self.output.this_node().to_owned(),
                    dest: src.to_owned(),
                    body: ReadResponse {
                        base: BaseMessageBody {
                            msg_type: MsgType::ReadOk,
                            msg_id: 0,
                            in_reply_to: Some(msg_id),
                        },
                        value,
                    },
                };
                if let Err(error) = self.output.send_response(&response) {
                    self.output.send_error(msg_id, src, &error);
                }
            }
            Ok(None) => self.key_does_not_exist(msg_id, src),
            Err(error) => self.output.send_error(msg_id, src, &error),
        }
    }

    /// Serves the `cas` of Maelstrom's `lin-kv` as a get of the key and a put
    /// that expects the version read, and answers it, with the code 20 for a
    /// key that doesn't exist, and 22 for a value that isn't `from`.
    pub async fn serve_cas(&self, c: &Message<Cas>) {
        let (msg_id, src) = (c.body.base.msg_id, c.src.as_str());
        let version = match self.read(c.body.key).await {
            Ok(Some((value, _))) if value != c.body.from => {
                let text = "precondition-failed";
                return self.output.send_error_with_code(msg_id, src, 22, text);
            }
            Ok(Some((_, version))) => version,
            Ok(None) => return self.key_does_not_exist(msg_id, src),
            Err(error) => return self.output.send_error(msg_id, src, &error),
        };
        let request = write_request(c.body.key, c.body.to, Some(version));
        match self.write(request).await {
            Ok(()) => self.send_ok(src, MsgType::CasOk, msg_id),
            Err(error) => self.output.send_error(msg_id, src, &error),
        }
    }

    async fn write(&self, request: WriteRequest) -> Result<(), String> {
        let response = self.write_call(&request).await.map_err(status_text)?;
        match response.puts.first().map(|put| put.status) {
            Some(status) if status == PbStatus::OK => Ok(()),
            status => Err(format!("Failed to perform write op: {status:?}")),
        }
    }

    /// Applies `request` on a write stream of its own, which ends, dropped,
    /// once the response arrives.
    async fn write_call(&self, request: &WriteRequest) -> Result<WriteResponse, Status> {
        let connection = self.pool.replication_rpc(&self.public)?;
        let mut headers = HeaderMap::new();
        headers.insert(METADATA_SHARD_ID, HeaderValue::from_static("0"));
        headers.insert(
            METADATA_NAMESPACE,
            HeaderValue::from_static(DEFAULT_NAMESPACE),
        );
        let stream = connection
            .new_stream(WRITE_STREAM, RpcType::BidiStream, headers, None)
            .await?;
        let stream = GenericClientStream::<WriteRequest, WriteResponse>::new(stream);
        stream.send(request).await?;
        let response = stream.recv().await?;
        response.ok_or_else(|| Status::new(oxia_error::Code::Internal, "no response"))
    }

    /// The value of `key`, and its version, or None if it doesn't exist.
    async fn read(&self, key: i64) -> Result<Option<(i64, i64)>, String> {
        let request = ReadRequest {
            shard: Some(0),
            gets: vec![GetRequest {
                key: key.to_string(),
                include_value: true,
                ..GetRequest::default()
            }],
            ..ReadRequest::default()
        };
        let response = self.read_call(&request).await.map_err(status_text)?;
        let get = response.gets.into_iter().next().unwrap_or_default();
        if get.status == PbStatus::KEY_NOT_FOUND {
            return Ok(None);
        }
        if get.status != PbStatus::OK {
            return Err(format!("Failed to perform read op: {:?}", get.status));
        }
        let value = String::from_utf8_lossy(get.value.as_deref().unwrap_or_default());
        let value = value
            .parse()
            .map_err(|_| format!("invalid stored value {value:?}"))?;
        Ok(Some((value, get.version.version_id)))
    }

    async fn read_call(&self, request: &ReadRequest) -> Result<PbReadResponse, Status> {
        let connection = self.pool.replication_rpc(&self.public)?;
        let stream = connection
            .new_stream(READ, RpcType::ServerStream, HeaderMap::new(), None)
            .await?;
        let stream = GenericClientStream::<ReadRequest, PbReadResponse>::new(stream);
        stream.send(request).await?;
        stream.close_send();
        let response = stream.recv().await?;
        response.ok_or_else(|| Status::new(oxia_error::Code::Internal, "no response"))
    }

    pub(super) async fn call<Res: buffa::Message + Default>(
        &self,
        target: &str,
        method: &str,
        request: &impl buffa::Message,
    ) -> Result<Res, String> {
        let connection = self.pool.replication_rpc(target).map_err(status_text)?;
        let request = Bytes::from(request.encode_to_vec());
        let response = connection.invoke(method, request, HeaderMap::new(), None);
        let response = response.await.map_err(status_text)?;
        Res::decode_from_slice(&response).map_err(|error| error.to_string())
    }
}

fn write_request(key: i64, value: i64, expected_version_id: Option<i64>) -> WriteRequest {
    WriteRequest {
        shard: Some(0),
        puts: vec![PutRequest {
            key: key.to_string(),
            value: value.to_string().into_bytes(),
            expected_version_id,
            ..PutRequest::default()
        }],
        ..WriteRequest::default()
    }
}
