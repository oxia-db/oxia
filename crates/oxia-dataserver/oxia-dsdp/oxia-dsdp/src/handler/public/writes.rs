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

//! Write and WriteStream.

use std::future::poll_fn;
use std::pin::pin;
use std::task::Poll;

use buffa::Message;
use bytes::Bytes;
use http::HeaderMap;
use oxia_error::{Code, Status};
use oxia_proto::io::oxia::proto::v1::WriteRequest;
use roble::Fs;
use tokio::sync::mpsc;

use super::public::{Called, complain, decode_error};
use crate::controller::shard_director::ShardDirector;
use crate::controller::term::Role;
use crate::error::ShardError;
use crate::rpc::rpc_provider::ReplicationRpc;
use oxia_dsapi::error::Cancelled;
use oxia_dsapi::headers::{METADATA_NAMESPACE, METADATA_SHARD_ID, read_header, read_header_int64};
use oxia_dsapi::stream::{Replies, Requests};

pub(super) const MAX_WRITE_STREAM_PENDING_WRITES: usize = 1024;

/// Serves `Write`: the changes that `message` holds.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn write<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    message: &[u8],
) -> Result<Bytes, Status> {
    let request = decode_write(message)?;
    let called = Called::find(director, request.shard)?;
    validate_keys(&request)?;
    let response = called
        .shard
        .write(request)
        .await
        .map_err(|error| called.complain("Failed to perform write operation", error))?;
    Ok(response.encode_to_bytes())
}

/// The shard of a `WriteStream` whose call carries `headers`: its `shard-id`
/// header. As Go, which reads it for its logs, the call must also name its
/// `namespace`.
///
/// # Errors
///
/// If either header is missing, repeated, or the shard isn't an integer.
pub fn write_stream_shard(headers: &HeaderMap) -> Result<i64, Status> {
    let shard = read_header_int64(headers, METADATA_SHARD_ID)?;
    read_header(headers, METADATA_NAMESPACE)?;
    Ok(shard)
}

/// Serves `WriteStream`: the changes of `shard` that `requests` hold, which are
/// answered in their order. A client whose responses are not read stops
/// sending, as Go's write stream takes a slot for a response before it writes.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn write_stream<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    shard: i64,
    mut requests: Requests,
    replies: Replies,
) -> Result<(), Status> {
    let called = &Called::find(director, Some(shard))?;
    let (pending, mut written) = mpsc::channel(MAX_WRITE_STREAM_PENDING_WRITES);
    let receiving = async move {
        loop {
            let slot = pending.reserve().await;
            let slot = slot.expect("the responses are sent while the requests are received");
            let Some(message) = requests.next().await? else {
                break;
            };
            let request = decode_write(&message)?;
            validate_keys(&request)?;
            slot.send(called.shard.propose_write(request).await?);
        }
        // The stream ends with the last response
        drop(pending);
        std::future::pending::<Result<(), Status>>().await
    };
    let sending = async {
        while let Some(response) = written.recv().await {
            replies.send(response.await?.encode_to_vec()).await?;
        }
        Ok::<(), Status>(())
    };
    let (mut receiving, mut sending) = (pin!(receiving), pin!(sending));
    // Both may wait for a write that no follower takes
    let mut client_gone = pin!(replies.client_gone());
    let streaming = poll_fn(|cx| {
        if client_gone.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(Cancelled.into()));
        }
        if let Poll::Ready(Err(status)) = receiving.as_mut().poll(cx) {
            return Poll::Ready(Err(status));
        }
        sending.as_mut().poll(cx)
    });
    // As Go's, a stream ends once the leader closes, with a status that the
    // client retries on the shard's next leader
    let ended = called.shard.until_closed(streaming).await;
    let ended = ended.map_err(|error| {
        let error = match error {
            ShardError::Closed => ShardError::NotLeader { role: Role::Leader },
            error => error,
        };
        called.complain("Failed to perform write operation", error)
    })?;
    ended.map_err(|error| complain("Failed to perform write operation", error))
}

fn decode_write(mut message: &[u8]) -> Result<WriteRequest, Status> {
    WriteRequest::decode(&mut message).map_err(decode_error)
}

/// Checks that the keys of `request` are UTF-8, as Go's `ValidateKeys`.
fn validate_keys(request: &WriteRequest) -> Result<(), Status> {
    let invalid = |what: &str, key: &[u8]| {
        Status::new(
            Code::InvalidArgument,
            format!(
                "oxia: {what} is not valid UTF-8: {:?}",
                key.escape_ascii().to_string()
            ),
        )
    };
    for put in &request.puts {
        if std::str::from_utf8(&put.key).is_err() {
            return Err(invalid("put key", &put.key));
        }
    }
    for delete in &request.deletes {
        if std::str::from_utf8(&delete.key).is_err() {
            return Err(invalid("delete key", &delete.key));
        }
    }
    for range in &request.delete_ranges {
        if std::str::from_utf8(&range.start_inclusive).is_err()
            || std::str::from_utf8(&range.end_exclusive).is_err()
        {
            return Err(Status::new(
                Code::InvalidArgument,
                format!(
                    "oxia: delete range bound is not valid UTF-8: [{:?}, {:?})",
                    range.start_inclusive.escape_ascii().to_string(),
                    range.end_exclusive.escape_ascii().to_string()
                ),
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../test/handler/public/writes.rs"]
mod tests;
