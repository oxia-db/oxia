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

//! Read, List and RangeScan, which send their results in batches.

use buffa::encoding::varint_len;
use buffa::types::put_len_delimited_header;
use buffa::{Message, MessageView, SizeCache};
use oxia_common::rpc::grpc::Status;
use oxia_proto::io::oxia::proto::v1::{
    GetResponse, ListRequestView, ListResponse, RangeScanRequestView, RangeScanResponse,
    ReadRequestView,
};
use oxia_proto::replication::Feature;
use roble::Fs;

use super::public_rpc_server::{decode_error, request, send};
use crate::controller::lead::leader_controller::{LeaderController, LeaderError};
use crate::router::stream::ShardEnd;
use crate::rpc::rpc_provider::ReplicationRpc;

pub(super) const MAX_TOTAL_SCAN_BATCH_COUNT: usize = 1000;
const MAX_TOTAL_LIST_KEY_SIZE: usize = 2 << (10 * 2);
pub(super) const MAX_TOTAL_READ_VALUE_SIZE: usize = 2 << (10 * 2);

pub(super) async fn read<F: Fs + 'static, R: ReplicationRpc + 'static>(
    leader: &LeaderController<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    let request = ReadRequestView::decode_view(&message).map_err(decode_error)?;
    let mut batch = Vec::new();
    let mut bytes = 0;
    leader
        .read(&request, async |response: &GetResponse| {
            bytes += size_bytes(response.value.as_ref().map_or(0, Vec::len));
            push_response(&mut batch, response);
            if bytes >= MAX_TOTAL_READ_VALUE_SIZE {
                bytes = 0;
                send_batch(stream, &mut batch).await?;
            }
            Ok(())
        })
        .await?;
    if !batch.is_empty() {
        send(stream, batch).await?;
    }
    Ok(())
}

pub(super) async fn list<F: Fs + 'static, R: ReplicationRpc + 'static>(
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

pub(super) async fn range_scan<F: Fs + 'static, R: ReplicationRpc + 'static>(
    leader: &LeaderController<F, R>,
    stream: &ShardEnd,
) -> Result<(), Status> {
    let Some(message) = request(stream).await else {
        return Ok(());
    };
    let mut request = RangeScanRequestView::decode_view(&message).map_err(decode_error)?;
    request.end_inclusive = includes_range_end(leader, request.end_inclusive);
    let end_inclusive = request.end_inclusive;
    // What the encoding of each response has after its records
    let rest = RangeScanResponse {
        end_inclusive,
        ..RangeScanResponse::default()
    };
    let mut batch = Vec::new();
    let mut records = 0;
    let mut bytes = 0;
    let mut sent = false;
    leader
        .range_scan(&request, async |record: &GetResponse| {
            bytes += record.value.as_ref().map_or(0, Vec::len);
            records += 1;
            push_response(&mut batch, record);
            if records >= MAX_TOTAL_SCAN_BATCH_COUNT || bytes >= MAX_TOTAL_READ_VALUE_SIZE {
                records = 0;
                bytes = 0;
                sent = true;
                rest.encode(&mut batch);
                send_batch(stream, &mut batch).await?;
            }
            Ok(())
        })
        .await?;
    if !batch.is_empty() || (end_inclusive && !sent) {
        rest.encode(&mut batch);
        send(stream, batch).await?;
    }
    Ok(())
}

/// Appends `response` to `batch`, the encoding of a `ReadResponse` or of a
/// `RangeScanResponse`, as the next of its `gets` or `records`: the field 1 of
/// both. Building the message first would take a copy of each response (D39).
fn push_response(batch: &mut Vec<u8>, response: &GetResponse) {
    let mut sizes = SizeCache::new();
    let len = u64::from(response.compute_size(&mut sizes));
    // At once, so that a batch of one response allocates once
    batch.reserve(1 + varint_len(len) + len as usize);
    put_len_delimited_header(1, len, batch);
    response.write_to(&mut sizes, batch);
}

/// Sends `batch`, whose buffer goes with it, and leaves an empty one with as
/// much room, which the next responses fill without growing it again (D39).
async fn send_batch(stream: &ShardEnd, batch: &mut Vec<u8>) -> Result<(), LeaderError> {
    let room = batch.capacity();
    send(stream, std::mem::take(batch)).await?;
    // Only now: a stream that waits for its client holds no spare buffer
    *batch = Vec::with_capacity(room);
    Ok(())
}

fn includes_range_end<F: Fs + 'static, R: ReplicationRpc + 'static>(
    leader: &LeaderController<F, R>,
    end_inclusive: bool,
) -> bool {
    end_inclusive && leader.is_feature_enabled(Feature::FEATURE_RANGE_END_INCLUSIVE)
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
