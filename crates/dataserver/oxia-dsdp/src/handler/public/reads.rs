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

use buffa::types::put_len_delimited_header;
use buffa::{Message, MessageView, SizeCache};
use oxia_error::Status;
use oxia_proto::io::oxia::proto::v1::{
    GetResponse, ListRequestView, ListResponse, RangeScanRequestView, RangeScanResponse,
    ReadRequestView,
};
use oxia_proto::replication::Feature;
use roble::Fs;

use super::public::Called;
use crate::rpc::rpc_provider::ReplicationRpc;
use crate::shard::director::ShardDirector;
use oxia_dsapi::error::decode_error;
use oxia_dsapi::stream::ReplySink;

pub(super) const MAX_TOTAL_SCAN_BATCH_COUNT: usize = 1000;
pub(super) const MAX_TOTAL_LIST_KEY_SIZE: usize = 2 << (10 * 2);
pub(super) const MAX_TOTAL_READ_VALUE_SIZE: usize = 2 << (10 * 2);

/// Serves `Read`: the records of the keys that `message` names, in batches.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn read<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    message: &[u8],
    replies: &impl ReplySink,
) -> Result<(), Status> {
    let request = ReadRequestView::decode_view(message).map_err(decode_error)?;
    let called = Called::find(director, request.shard)?;
    let mut batch = Vec::new();
    let mut last_len = 0;
    let mut bytes = 0;
    called
        .shard
        .read(&request, async |response: &GetResponse| {
            bytes += size_bytes(response.value.as_ref().map_or(0, Vec::len));
            push_response(&mut batch, last_len, response);
            if bytes >= MAX_TOTAL_READ_VALUE_SIZE {
                bytes = 0;
                last_len = batch.len();
                replies.send(std::mem::take(&mut batch)).await?;
            }
            Ok(())
        })
        .await
        .map_err(|error| called.complain("Failed to perform read operation", error))?;
    if !batch.is_empty() {
        replies.send(batch).await?;
    }
    Ok(())
}

/// Serves `List`: the keys of the range that `message` names, in batches.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn list<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    message: &[u8],
    replies: &impl ReplySink,
) -> Result<(), Status> {
    let mut request = ListRequestView::decode_view(message).map_err(decode_error)?;
    let called = Called::find(director, request.shard)?;
    request.end_inclusive = includes_range_end(&called, request.end_inclusive).await?;
    let end_inclusive = request.end_inclusive;
    // What the encoding of each response has after its keys
    let rest = ListResponse {
        end_inclusive,
        ..ListResponse::default()
    };
    let mut batch = Vec::new();
    let mut last_len = 0;
    let mut bytes = 0;
    let mut sent = false;
    called
        .shard
        .list(&request, async |key: &[u8]| {
            bytes += size_bytes(key.len());
            push_header(&mut batch, last_len, key.len());
            batch.extend_from_slice(key);
            if bytes >= MAX_TOTAL_LIST_KEY_SIZE {
                bytes = 0;
                sent = true;
                rest.encode(&mut batch);
                last_len = batch.len();
                replies.send(std::mem::take(&mut batch)).await?;
            }
            Ok(())
        })
        .await
        .map_err(|error| called.complain("Failed to perform list operation", error))?;
    if !batch.is_empty() || (end_inclusive && !sent) {
        rest.encode(&mut batch);
        replies.send(batch).await?;
    }
    Ok(())
}

/// Serves `RangeScan`: the records of the range that `message` names, in
/// batches.
///
/// # Errors
///
/// The status that the call ends with.
pub async fn range_scan<F: Fs + 'static, R: ReplicationRpc + 'static>(
    director: &ShardDirector<F, R>,
    message: &[u8],
    replies: &impl ReplySink,
) -> Result<(), Status> {
    let mut request = RangeScanRequestView::decode_view(message).map_err(decode_error)?;
    let called = Called::find(director, request.shard)?;
    request.end_inclusive = includes_range_end(&called, request.end_inclusive).await?;
    let end_inclusive = request.end_inclusive;
    // What the encoding of each response has after its records
    let rest = RangeScanResponse {
        end_inclusive,
        ..RangeScanResponse::default()
    };
    let mut batch = Vec::new();
    let mut last_len = 0;
    let mut records = 0;
    let mut bytes = 0;
    let mut sent = false;
    called
        .shard
        .range_scan(&request, async |record: &GetResponse| {
            bytes += record.value.as_ref().map_or(0, Vec::len);
            records += 1;
            push_response(&mut batch, last_len, record);
            if records >= MAX_TOTAL_SCAN_BATCH_COUNT || bytes >= MAX_TOTAL_READ_VALUE_SIZE {
                records = 0;
                bytes = 0;
                sent = true;
                rest.encode(&mut batch);
                last_len = batch.len();
                replies.send(std::mem::take(&mut batch)).await?;
            }
            Ok(())
        })
        .await
        .map_err(|error| called.complain("Failed to perform range scan operation", error))?;
    if !batch.is_empty() || (end_inclusive && !sent) {
        rest.encode(&mut batch);
        replies.send(batch).await?;
    }
    Ok(())
}

/// Appends `response` to `batch`, the encoding of a `ReadResponse` or of a
/// `RangeScanResponse`, as the next of its `gets` or `records`.
fn push_response(batch: &mut Vec<u8>, last_len: usize, response: &GetResponse) {
    let mut sizes = SizeCache::new();
    let len = response.compute_size(&mut sizes);
    push_header(batch, last_len, len as usize);
    response.write_to(&mut sizes, batch);
}

/// Starts the next of the `gets`, `keys` or `records` of the message that
/// `batch` encodes, its field 1: appends the header, with room for the `len`
/// bytes that the caller appends after it. Building the message first would
/// take a copy of each of them (D39).
///
/// A batch leaves with its buffer. The first header of the next one takes
/// another, with the length of the last message, `last_len`, and an eighth
/// more: enough for a message that is a little longer.
fn push_header(batch: &mut Vec<u8>, last_len: usize, len: usize) {
    let size = 1 + size_bytes(len);
    let room = if batch.is_empty() {
        last_len + last_len / 8
    } else {
        0
    };
    batch.reserve(size.max(room));
    put_len_delimited_header(1, len as u64, batch);
}

/// Whether a read includes the end of its range, as it asks with `end_inclusive`: only a
/// shard with the feature does.
async fn includes_range_end<F: Fs + 'static, R: ReplicationRpc + 'static>(
    called: &Called<'_, F, R>,
    end_inclusive: bool,
) -> Result<bool, Status> {
    if !end_inclusive {
        return Ok(false);
    }
    let feature = Feature::FEATURE_RANGE_END_INCLUSIVE;
    let enabled = called.shard.is_feature_enabled(feature).await;
    enabled.map_err(|error| called.complain("Failed to read the features of the shard", error))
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
