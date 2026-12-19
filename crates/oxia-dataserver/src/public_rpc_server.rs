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

//! The calls of the public port that are for a shard, from
//! `public_rpc_server.go`. The router has answered the others, and checked
//! the shard and the authority of these.

use std::future::poll_fn;
use std::pin::pin;
use std::task::Poll;

use buffa::{Message, MessageView};
use bytes::Bytes;
use oxia_common::constant::ProtocolError;
use oxia_common::rpc::grpc::{Code, Status};
use oxia_proto::io::oxia::proto::v1::{
    CloseSessionRequestView, CreateSessionRequestView, GetResponse, GetSequenceUpdatesRequestView,
    GetSequenceUpdatesResponse, KeepAliveResponse, ListRequestView, ListResponse,
    NotificationsRequestView, RangeScanRequestView, RangeScanResponse, ReadRequestView,
    ReadResponse, SessionHeartbeatView, WriteRequest,
};
use oxia_proto::replication::Feature;
use roble::Fs;
use tokio::sync::mpsc;

use crate::controller::lead::leader_controller::{LeaderController, LeaderError};
use crate::controller::lead::session_manager::SessionError;
use crate::controller::shards_director::ShardDirector;
use crate::router::service::not_leader;
use crate::router::stream::{ShardEnd, ToShard};
use crate::rpc::rpc_provider::ReplicationRpc;

#[cfg(test)]
mod tests;

const MAX_TOTAL_SCAN_BATCH_COUNT: usize = 1000;
const MAX_TOTAL_LIST_KEY_SIZE: usize = 2 << (10 * 2);
const MAX_TOTAL_READ_VALUE_SIZE: usize = 2 << (10 * 2);
const MAX_WRITE_STREAM_PENDING_WRITES: usize = 1024;

/// Serves `stream`, a call of the public port to the shard of `director`.
pub(crate) async fn serve<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    stream: ShardEnd,
) {
    let status = match director.get_leader() {
        Err(ProtocolError::NodeIsNotLeader) => {
            Err(not_leader(director.shard(), Some(director.assignments())))
        }
        Err(error) => Err(Status::from(error)),
        Ok(leader) => match stream.head().method.name {
            "Write" => write(&leader, &stream).await,
            "WriteStream" => write_stream(&leader, &stream).await,
            "Read" => read(&leader, &stream).await,
            "List" => list(&leader, &stream).await,
            "RangeScan" => range_scan(&leader, &stream).await,
            "GetNotifications" => get_notifications(&leader, &stream).await,
            "GetSequenceUpdates" => get_sequence_updates(&leader, &stream).await,
            "CreateSession" => create_session(&leader, &stream).await,
            "KeepAlive" => keep_alive(&leader, &stream).await,
            "CloseSession" => close_session(&leader, &stream).await,
            name => Err(Status::new(
                Code::Unimplemented,
                format!("method {name} not implemented"),
            )),
        },
    };
    stream.close(status.err().unwrap_or_else(ok));
}

async fn write<F: Fs + 'static, R: ReplicationRpc + 'static>(
    leader: &LeaderController<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    let request = WriteRequest::decode(&mut &message[..]).map_err(decode_error)?;
    validate_keys(&request)?;
    let response = leader.write(request).await?;
    respond(stream, response.encode_to_vec()).await
}

async fn write_stream<F: Fs + 'static, R: ReplicationRpc + 'static>(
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
                ToShard::HalfClose => return Ok(()),
                ToShard::Cancel => return Err(cancelled()),
            };
            let request = WriteRequest::decode(&mut &message[..]).map_err(decode_error)?;
            validate_keys(&request)?;
            slot.send(leader.propose_write(request).await?);
        }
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
    let mut received = false;
    let streaming = poll_fn(|cx| {
        if !received && let Poll::Ready(result) = receiving.as_mut().poll(cx) {
            result?;
            received = true;
        }
        sending.as_mut().poll(cx)
    });
    // As Go's, a stream ends once the leader closes, with a status that the
    // client retries on the shard's next leader
    leader
        .until_closed(streaming)
        .await
        .map_err(|_| Status::from(LeaderError::NotLeader))?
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

async fn read<F: Fs + 'static, R: ReplicationRpc + 'static>(
    leader: &LeaderController<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    let request = ReadRequestView::decode_view(&message).map_err(decode_error)?;
    let mut batch = ReadResponse::default();
    let mut bytes = 0;
    leader
        .read(&request, async |response: &GetResponse| {
            bytes += size_bytes(response.value.as_ref().map_or(0, Vec::len));
            batch.gets.push(response.clone());
            if bytes >= MAX_TOTAL_READ_VALUE_SIZE {
                bytes = 0;
                send(stream, std::mem::take(&mut batch).encode_to_vec()).await?;
            }
            Ok(())
        })
        .await?;
    if !batch.gets.is_empty() {
        send(stream, batch.encode_to_vec()).await?;
    }
    Ok(())
}

async fn list<F: Fs + 'static, R: ReplicationRpc + 'static>(
    leader: &LeaderController<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    let mut request = ListRequestView::decode_view(&message).map_err(decode_error)?;
    request.end_inclusive = includes_range_end(leader, request.end_inclusive);
    let end_inclusive = request.end_inclusive;
    let new_batch = || ListResponse {
        end_inclusive,
        ..ListResponse::default()
    };
    let mut batch = new_batch();
    let mut bytes = 0;
    let mut sent = false;
    leader
        .list(&request, async |key: &[u8]| {
            bytes += size_bytes(key.len());
            batch.keys.push(key.to_vec());
            if bytes >= MAX_TOTAL_LIST_KEY_SIZE {
                bytes = 0;
                sent = true;
                send(
                    stream,
                    std::mem::replace(&mut batch, new_batch()).encode_to_vec(),
                )
                .await?;
            }
            Ok(())
        })
        .await?;
    if !batch.keys.is_empty() || (end_inclusive && !sent) {
        send(stream, batch.encode_to_vec()).await?;
    }
    Ok(())
}

async fn range_scan<F: Fs + 'static, R: ReplicationRpc + 'static>(
    leader: &LeaderController<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    let mut request = RangeScanRequestView::decode_view(&message).map_err(decode_error)?;
    request.end_inclusive = includes_range_end(leader, request.end_inclusive);
    let end_inclusive = request.end_inclusive;
    let new_batch = || RangeScanResponse {
        end_inclusive,
        ..RangeScanResponse::default()
    };
    let mut batch = new_batch();
    let mut bytes = 0;
    let mut sent = false;
    leader
        .range_scan(&request, async |record: &GetResponse| {
            bytes += record.value.as_ref().map_or(0, Vec::len);
            batch.records.push(record.clone());
            if batch.records.len() >= MAX_TOTAL_SCAN_BATCH_COUNT
                || bytes >= MAX_TOTAL_READ_VALUE_SIZE
            {
                bytes = 0;
                sent = true;
                send(
                    stream,
                    std::mem::replace(&mut batch, new_batch()).encode_to_vec(),
                )
                .await?;
            }
            Ok(())
        })
        .await?;
    if !batch.records.is_empty() || (end_inclusive && !sent) {
        send(stream, batch.encode_to_vec()).await?;
    }
    Ok(())
}

async fn get_notifications<F: Fs + 'static, R: ReplicationRpc + 'static>(
    leader: &LeaderController<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    let request = NotificationsRequestView::decode_view(&message).map_err(decode_error)?;
    tracing::debug!(shard = request.shard, "Get notifications");
    // The codec sends the encoded batch as it is
    let notifications = leader.get_notifications(&request, async |_, batch: &[u8]| {
        send(stream, batch.to_vec()).await
    });
    until_cancelled(stream, notifications)
        .await?
        .map_err(|error| complain("Failed to handle notifications request", error))
}

async fn get_sequence_updates<F: Fs + 'static, R: ReplicationRpc + 'static>(
    leader: &LeaderController<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    let request = GetSequenceUpdatesRequestView::decode_view(&message).map_err(decode_error)?;
    tracing::debug!(shard = request.shard, "Get sequence update request");
    let mut waiter = leader.get_sequence_updates(&request).await?;
    let updates = async {
        let mut key = Vec::new();
        while waiter.receive(&mut key).await {
            let response = GetSequenceUpdatesResponse {
                highest_sequence_key: key.clone(),
                ..GetSequenceUpdatesResponse::default()
            };
            respond(stream, response.encode_to_vec()).await?;
        }
        Ok(())
    };
    until_cancelled(stream, updates).await?
}

async fn create_session<F: Fs + 'static, R: ReplicationRpc + 'static>(
    leader: &LeaderController<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    let request = CreateSessionRequestView::decode_view(&message).map_err(decode_error)?;
    let response = leader
        .create_session(&request)
        .await
        .map_err(|error| complain("Failed to create session", error))?;
    respond(stream, response.encode_to_vec()).await
}

async fn keep_alive<F: Fs + 'static, R: ReplicationRpc + 'static>(
    leader: &LeaderController<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    let request = SessionHeartbeatView::decode_view(&message).map_err(decode_error)?;
    tracing::debug!(
        shard = request.shard,
        session = request.session_id,
        "Session keep alive"
    );
    leader
        .keep_alive(request.session_id)
        .await
        .map_err(|error| complain("Failed to listen to heartbeats", error))?;
    respond(stream, KeepAliveResponse::default().encode_to_vec()).await
}

async fn close_session<F: Fs + 'static, R: ReplicationRpc + 'static>(
    leader: &LeaderController<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    let request = CloseSessionRequestView::decode_view(&message).map_err(decode_error)?;
    let response = leader
        .close_session(&request)
        .await
        .map_err(|error| match error {
            LeaderError::Session(SessionError::SessionNotFound) => Status::from(error),
            error => complain("Failed to close session", error),
        })?;
    respond(stream, response.encode_to_vec()).await
}

/// The status of `error`, which is logged, as Go's `complain`: not at all
/// for a call that its client cancelled, and at debug level for the
/// failures that redirect the client to another node.
fn complain(message: &str, error: LeaderError) -> Status {
    let cancelled = matches!(error, LeaderError::Cancelled);
    let status = Status::from(error);
    match ProtocolError::from_status(&status) {
        _ if cancelled => {}
        Some(ProtocolError::NodeIsNotLeader | ProtocolError::ResourceUnavailable) => {
            tracing::debug!(error = %status.message(), "{message}");
        }
        _ => tracing::warn!(error = %status.message(), "{message}"),
    }
    status
}

fn includes_range_end<F: Fs + 'static, R: ReplicationRpc + 'static>(
    leader: &LeaderController<F, R>,
    end_inclusive: bool,
) -> bool {
    end_inclusive && leader.is_feature_enabled(Feature::FEATURE_RANGE_END_INCLUSIVE)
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

/// The bytes that a field of `len` bytes takes, as protowire's `SizeBytes`.
fn size_bytes(len: usize) -> usize {
    let mut varint = 1;
    let mut value = len >> 7;
    while value != 0 {
        varint += 1;
        value >>= 7;
    }
    varint + len
}

async fn send(stream: &ShardEnd, message: Vec<u8>) -> Result<(), LeaderError> {
    stream
        .send(Bytes::from(message))
        .await
        .map_err(|_| LeaderError::Cancelled)
}

/// Runs `call` until the client of `stream` cancels it, after its request,
/// as Go's streams end with their context.
async fn until_cancelled<T>(stream: &ShardEnd, call: impl Future<Output = T>) -> Result<T, Status> {
    let cancelled_by_client = async { while stream.next().await != ToShard::Cancel {} };
    let (mut call, mut cancelled_by_client) = (pin!(call), pin!(cancelled_by_client));
    poll_fn(|cx| {
        if let Poll::Ready(output) = call.as_mut().poll(cx) {
            return Poll::Ready(Ok(output));
        }
        cancelled_by_client
            .as_mut()
            .poll(cx)
            .map(|()| Err(cancelled()))
    })
    .await
}

pub(crate) fn cancelled() -> Status {
    Status::new(Code::Canceled, "context canceled")
}

/// The request message of a unary call, or none if the client went away
/// before it sent it.
pub(crate) async fn request(stream: &ShardEnd) -> Option<Bytes> {
    stream.grant(1);
    match stream.next().await {
        ToShard::Message(message) => Some(message),
        ToShard::HalfClose | ToShard::Cancel => None,
    }
}

/// Sends the response message of a unary call.
pub(crate) async fn respond(stream: &ShardEnd, message: Vec<u8>) -> Result<(), Status> {
    stream
        .send(Bytes::from(message))
        .await
        .map_err(|_| cancelled())
}

pub(crate) fn decode_error(error: buffa::DecodeError) -> Status {
    Status::new(
        Code::Internal,
        format!("error decoding the request message: {error}"),
    )
}

pub(crate) fn ok() -> Status {
    Status::new(Code::Ok, "")
}
