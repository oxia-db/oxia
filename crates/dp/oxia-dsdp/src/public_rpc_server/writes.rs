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

use std::convert::Infallible;
use std::future::poll_fn;
use std::pin::pin;
use std::task::Poll;

use buffa::Message;
use bytes::Bytes;
use oxia_error::{Code, Status};
use oxia_proto::io::oxia::proto::v1::WriteRequest;
use roble::Fs;
use tokio::sync::mpsc;

use super::public_rpc_server::{cancelled, complain, decode_error, request, respond};
use crate::controller::lead::leader_controller::{LeaderController, LeaderError};
use crate::router::stream::{ShardEnd, ToShard};
use crate::rpc::rpc_provider::ReplicationRpc;

pub(super) const MAX_WRITE_STREAM_PENDING_WRITES: usize = 1024;

pub(super) async fn write<F: Fs + 'static, R: ReplicationRpc + 'static>(
    leader: &LeaderController<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    let request = WriteRequest::decode(&mut &message[..]).map_err(decode_error)?;
    validate_keys(&request)?;
    let response = leader
        .write(request)
        .await
        .map_err(|error| complain("Failed to perform write operation", error))?;
    respond(stream, response.encode_to_vec()).await
}

pub(super) async fn write_stream<F: Fs + 'static, R: ReplicationRpc + 'static>(
    leader: &LeaderController<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let (pending, mut responses) = mpsc::channel(MAX_WRITE_STREAM_PENDING_WRITES);
    let receiving = async move {
        loop {
            let (slot, frame) = reserve(&pending, stream).await?;
            let frame = match frame {
                Some(frame) => frame,
                None => {
                    stream.grant(1);
                    stream.next().await
                }
            };
            let message = match frame {
                ToShard::Message(message) => message,
                ToShard::HalfClose => break,
                ToShard::Cancel => return Err(cancelled()),
            };
            let request = WriteRequest::decode(&mut &message[..]).map_err(decode_error)?;
            validate_keys(&request)?;
            slot.send(leader.propose_write(request).await?);
        }
        // The stream ends with the last response, unless its client cancels it
        // first
        drop(pending);
        while stream.next().await != ToShard::Cancel {}
        Err::<Infallible, Status>(cancelled())
    };
    let sending = async {
        while let Some(written) = responses.recv().await {
            let response = written.await?;
            stream
                .send(Bytes::from(response.encode_to_vec()))
                .await
                .map_err(|_| cancelled())?;
        }
        Ok::<(), Status>(())
    };
    let (mut receiving, mut sending) = (pin!(receiving), pin!(sending));
    let streaming = poll_fn(|cx| {
        if let Poll::Ready(Err(status)) = receiving.as_mut().poll(cx) {
            return Poll::Ready(Err(status));
        }
        sending.as_mut().poll(cx)
    });
    // As Go's, a stream ends once the leader closes, with a status that the
    // client retries on the shard's next leader
    leader
        .until_closed(streaming)
        .await
        .map_err(|_| Status::from(LeaderError::NotLeader))?
        .map_err(|error| complain("Failed to perform write operation", error))
}

/// A slot of `pending` for the next write of `stream`, taken before the
/// client gets the credit of its request, as Go's write stream takes one
/// before it writes: a client whose responses are not read stops sending.
/// Meanwhile the client can still close its side, which is the frame
/// returned, or cancel the call, which fails the wait as Go's stream context.
async fn reserve<'a, T>(
    pending: &'a mpsc::Sender<T>,
    stream: &ShardEnd,
) -> Result<(mpsc::Permit<'a, T>, Option<ToShard>), Status> {
    let mut reserved = pin!(pending.reserve());
    let mut frame = None;
    poll_fn(|cx| {
        if let Poll::Ready(slot) = reserved.as_mut().poll(cx) {
            let slot = slot.expect("the responses are sent while the requests are received");
            return Poll::Ready(Ok((slot, frame.take())));
        }
        if frame.is_none()
            && let Poll::Ready(next) = pin!(stream.next()).poll(cx)
        {
            if next == ToShard::Cancel {
                return Poll::Ready(Err(cancelled()));
            }
            frame = Some(next);
        }
        Poll::Pending
    })
    .await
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
#[path = "../test/public_rpc_server/writes.rs"]
mod tests;
