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

//! The writes that a client streams to a shard.

use oxia_proto::io::oxia::proto::v1::{WriteRequest, WriteResponse};
use tokio::sync::mpsc;

use super::{Promise, ShardWriter};
use crate::error::ShardError;

/// The writes of a stream that wait for the client to take their responses.
pub const MAX_WRITE_STREAM_PENDING_WRITES: usize = 1024;

/// Has `shard` take the requests that `next` gives, and `answer` its responses, in their order: see
/// [`ShardWriter::write_stream`].
pub(super) async fn run<E: From<ShardError>>(
    shard: &impl ShardWriter,
    mut next: impl AsyncFnMut() -> Result<Option<WriteRequest>, E>,
    mut answer: impl AsyncFnMut(WriteResponse) -> Result<(), E>,
) -> Result<(), E> {
    // The writes that the shard took, in their order
    let (slots, mut written) =
        mpsc::channel::<Promise<WriteResponse>>(MAX_WRITE_STREAM_PENDING_WRITES);
    let receiving = async move {
        loop {
            // As Go's, which takes a slot for a response before it writes
            let slot = slots.reserve().await;
            let slot = slot.expect("the responses are sent while the requests are received");
            let Some(request) = next().await? else {
                break;
            };
            slot.send(shard.write(request).await?);
        }
        // The stream ends with the last response
        drop(slots);
        Ok::<(), E>(())
    };
    let sending = async {
        while let Some(response) = written.recv().await {
            answer(response.await?).await?;
        }
        Ok(())
    };
    tokio::select! {
        biased;
        Err(error) = receiving => Err(error),
        sent = sending => sent,
    }
}

#[cfg(test)]
#[path = "../test/shard/write_stream.rs"]
mod tests;
