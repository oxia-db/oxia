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

//! The install of the snapshot of a leader, in place of the log and the database.

use std::rc::Rc;

use buffa::{Message, MessageView};
use bytes::Bytes;
use oxia_async::CancellationToken;
use oxia_db::{Change, Database, DbError, INVALID_TERM, SnapshotLoader};
use oxia_proto::replication::{SnapshotChunkView, SnapshotResponse};
use roble::Fs;

use super::Follower;
use crate::SplitRange;
use crate::error::ShardError;
use crate::replica::Replica;
use crate::rpc::{ReplicationRpc, Replies, Requests, Stream};
use crate::shard::{Changed, ShardEnv, ShardRole, ShardState};

/// Replaces the log and the database of the shard in `role` with the snapshot of `stream`,
/// whose records outside the range of `split`, if any, go. The shard then follows the
/// leader, which gets the offset of the last entry that the snapshot holds.
///
/// The log goes at the first chunk, and the database once the last one is on disk. If the
/// install fails, the shard goes on, fenced, with the database that is on disk: its own
/// until then, whole. It fails too if `ctx` is cancelled while it waits for a chunk.
///
/// # Errors
///
/// - [`ShardError::InvalidTerm`]: the snapshot isn't of the term of the shard.
/// - [`ShardError::Unavailable`]: the stream, the log, the database, or the files of the
///   snapshot failed.
pub(crate) async fn install<F: Fs + 'static, R: ReplicationRpc + 'static>(
    role: impl ShardRole<F, R>,
    split: Option<SplitRange>,
    stream: Stream,
    ctx: &CancellationToken,
) -> Changed<F, R, ()> {
    let Stream {
        mut requests,
        replies,
    } = stream;
    let env = Rc::clone(role.replica().env());
    tracing::info!(
        namespace = env.namespace,
        shard = env.shard,
        term = role.replica().term().number,
        "Installing snapshot..."
    );
    let first = match first_chunk(role.replica(), &mut requests, ctx).await {
        Ok(Some(first)) => first,
        Ok(None) => return (Some(role.into()), Ok(())),
        Err(error) => return (Some(role.into()), Err(error)),
    };
    let replaced = replace(role.stop().await, &first, &mut requests, ctx).await;
    let replica = match replaced {
        Ok(replica) => replica,
        Err(error) => {
            let recovered = Replica::recover(env).await;
            return (recovered.map(ShardState::from), Err(error));
        }
    };
    if let Err(error) = take(&replica, split.as_ref(), &replies).await {
        return (Some(replica.into()), Err(error));
    }
    let follower = Follower::new(replica, split);
    follower.join();
    (Some(follower.into()), Ok(()))
}

/// The first chunk of a snapshot, if the leader sends one: the shard of `replica` stays as
/// it is until then.
async fn first_chunk<F: Fs, R>(
    replica: &Replica<F, R>,
    requests: &mut Requests,
    ctx: &CancellationToken,
) -> Result<Option<Bytes>, ShardError> {
    let term = replica.term().number;
    let first = next_chunk(requests, ctx, "failed to read first snapshot chunk");
    let Some(first) = first.await? else {
        return Ok(None);
    };
    let sent = decode_chunk(&first)?.term;
    if term != INVALID_TERM && sent != INVALID_TERM && term != sent {
        return Err(ShardError::InvalidTerm {
            term: sent,
            current: term,
        });
    }
    Ok(Some(first))
}

/// Removes the log and the database of `replica`, and opens those of the snapshot.
async fn replace<F: Fs + 'static, R: 'static>(
    replica: Replica<F, R>,
    first: &Bytes,
    requests: &mut Requests,
    ctx: &CancellationToken,
) -> Result<Replica<F, R>, ShardError> {
    let env = Rc::clone(replica.env());
    replica.delete_log().await?;
    let databases = &env.config.databases;
    let loader = databases.load_snapshot(&env.namespace, env.shard).await;
    let mut loader = loader.map_err(failed("failed to create snapshot loader"))?;
    let loaded = async {
        let size = load_chunks(&env, &mut loader, first, requests, ctx).await?;
        let completed = loader.complete().await;
        completed.map_err(failed("failed to complete snapshot"))?;
        Ok::<_, ShardError>(size)
    };
    let loaded = loaded.await;
    let _ = loader.close().await;
    let snapshot_size = loaded?;
    let opened = Replica::open(env, None).await;
    let replica = opened.map_err(|error| error.unavailable("failed to initialize database"))?;
    tracing::info!(
        namespace = replica.env().namespace,
        shard = replica.env().shard,
        term = replica.term().number,
        snapshot_size,
        commit_offset = replica.log().offsets().commit_offset(),
        "Successfully installed snapshot"
    );
    Ok(replica)
}

/// Keeps only the records of the range of `split`, if any, and tells the leader what the
/// snapshot holds.
async fn take<F: Fs + 'static, R>(
    replica: &Replica<F, R>,
    split: Option<&SplitRange>,
    replies: &Replies,
) -> Result<(), ShardError> {
    if let Some(split) = split {
        let timestamp = replica.env().now_millis();
        let filtered = replica.db().write(Change::Split {
            range: split,
            timestamp,
        });
        let filtered = filtered.await;
        filtered.map_err(failed("failed to filter snapshot for split"))?;
    }
    let response = SnapshotResponse {
        ack_offset: replica.log().offsets().applied_offset(),
        ..SnapshotResponse::default()
    };
    let sent = replies.send(response.encode_to_vec()).await;
    sent.map_err(|_| ShardError::StreamEnded.unavailable("failed to send snapshot response"))
}

async fn load_chunks<F: Fs, R>(
    env: &ShardEnv<F, R>,
    loader: &mut SnapshotLoader<F>,
    first: &Bytes,
    requests: &mut Requests,
    ctx: &CancellationToken,
) -> Result<usize, ShardError> {
    let mut size = load_chunk(env, loader, first).await?;
    while let Some(chunk) = next_chunk(requests, ctx, "failed to read snapshot chunk").await? {
        size += load_chunk(env, loader, &chunk).await?;
    }
    Ok(size)
}

async fn load_chunk<F: Fs, R>(
    env: &ShardEnv<F, R>,
    loader: &mut SnapshotLoader<F>,
    chunk: &Bytes,
) -> Result<usize, ShardError> {
    let chunk = decode_chunk(chunk)?;
    let name = String::from_utf8_lossy(chunk.name);
    tracing::info!(
        namespace = env.namespace,
        shard = env.shard,
        chunk_name = %name,
        chunk_size = chunk.content.len(),
        chunk_progress = format!("{}/{}", chunk.chunk_index, chunk.chunk_count),
        "Applying snapshot chunk"
    );
    let added = loader.add_chunk(&name, chunk.chunk_index, chunk.chunk_count, chunk.content);
    let added = added.await;
    added.map_err(failed("failed to add snapshot chunk"))?;
    Ok(chunk.content.len())
}

/// The next chunk of a snapshot, or none once the leader has sent them all. It may never come: it
/// waits as long as `ctx` lasts.
async fn next_chunk(
    requests: &mut Requests,
    ctx: &CancellationToken,
    context: &'static str,
) -> Result<Option<Bytes>, ShardError> {
    match ctx.run_until_cancelled(requests.next()).await {
        Some(Ok(next)) => Ok(next),
        Some(Err(_)) | None => Err(ShardError::StreamEnded.unavailable(context)),
    }
}

fn decode_chunk(chunk: &Bytes) -> Result<SnapshotChunkView<'_>, ShardError> {
    SnapshotChunkView::decode_view(chunk).map_err(ShardError::InvalidMessage)
}

/// An error of the database, which failed `context`.
fn failed(context: &'static str) -> impl Fn(DbError) -> ShardError {
    move |error| ShardError::from(error).unavailable(context)
}
