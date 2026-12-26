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

/// Replaces the log and the database of the shard in `role` with the snapshot of `stream`, of the
/// leader of `term`, or of one that doesn't say it, whose records outside the range of `split`, if
/// any, go. The shard then follows the leader, which gets the offset of the last entry that the
/// snapshot holds.
///
/// The snapshot loads beside the files of the shard, whose role has ended: until it is whole,
/// nothing that the shard has goes. An install that ends early, as the leader is gone or as `ctx`
/// is cancelled, leaves the shard fenced with all that it had. An election counts on that: a
/// member that answered with less than it acknowledged could cost the shard entries that are
/// committed.
///
/// From then on, nothing waits for another server. The log goes before the database: after a crash
/// between the two, it must not hold entries that the snapshot doesn't know. On a failure, the
/// shard goes on, fenced, with the database that is on disk, its own or the snapshot, whole, and
/// with the commit offset that its leaders told it.
///
/// # Errors
///
/// - [`ShardError::InvalidTerm`]: the snapshot isn't of the term of the shard.
/// - [`ShardError::Unavailable`]: the stream, the log, the database, or the files of the
///   snapshot failed.
pub(crate) async fn install<F: Fs + 'static, R: ReplicationRpc + 'static>(
    role: impl ShardRole<F, R>,
    term: i64,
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
    // Before the first chunk, which may never come: the leader of an earlier term may be gone
    if let Err(error) = check_snapshot_term(role.replica(), term) {
        return (Some(role.into()), Err(error));
    }
    let first = match first_chunk(role.replica(), &mut requests, ctx).await {
        Ok(Some(first)) => first,
        Ok(None) => return (Some(role.into()), Ok(())),
        Err(error) => return (Some(role.into()), Err(error)),
    };
    let replica = role.stop().await;
    let loaded = match load(&env, &first, &mut requests, ctx).await {
        Ok(loaded) => loaded,
        Err(error) => return (Some(replica.into()), Err(error)),
    };
    let heard = replica.log().offsets().heard_offset();
    let replica = match replace(replica, loaded).await {
        Ok(replica) => replica,
        Err(error) => {
            let recovered = Replica::recover(env).await;
            let recovered = recovered.inspect(|replica| replica.log().offsets().hear(heard));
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
    let first = next_chunk(requests, ctx, "failed to read first snapshot chunk");
    let Some(first) = first.await? else {
        return Ok(None);
    };
    check_snapshot_term(replica, decode_chunk(&first)?.term)?;
    Ok(Some(first))
}

/// Checks that a snapshot of the leader of `term`, or of one that doesn't say it, is for the shard
/// of `replica`: one without a term takes any.
fn check_snapshot_term<F: Fs, R>(replica: &Replica<F, R>, term: i64) -> Result<(), ShardError> {
    if term == INVALID_TERM || replica.term().number == INVALID_TERM {
        return Ok(());
    }
    replica.check_term(term)
}

/// A snapshot that is on disk, whole, beside the files of the shard.
struct Loaded<F: Fs> {
    loader: SnapshotLoader<F>,
    /// The size of its files.
    size: usize,
}

/// Loads the snapshot whose first chunk is `first`, and whose others `requests` hold.
async fn load<F: Fs, R>(
    env: &ShardEnv<F, R>,
    first: &Bytes,
    requests: &mut Requests,
    ctx: &CancellationToken,
) -> Result<Loaded<F>, ShardError> {
    let databases = &env.config.databases;
    let loader = databases.load_snapshot(&env.namespace, env.shard).await;
    let mut loader = loader.map_err(failed("failed to create snapshot loader"))?;
    let loaded = async {
        let size = load_chunks(env, &mut loader, first, requests, ctx).await?;
        let finished = loader.finish().await;
        finished.map_err(failed("failed to complete snapshot"))?;
        Ok(size)
    };
    match loaded.await {
        Ok(size) => Ok(Loaded { loader, size }),
        Err(error) => {
            // With the files that it wrote
            let _ = loader.close().await;
            Err(error)
        }
    }
}

/// Puts the snapshot that is `loaded` in the place of the log and of the database of `replica`,
/// and opens it.
async fn replace<F: Fs + 'static, R: 'static>(
    replica: Replica<F, R>,
    loaded: Loaded<F>,
) -> Result<Replica<F, R>, ShardError> {
    let env = Rc::clone(replica.env());
    let Loaded { mut loader, size } = loaded;
    let replaced = async {
        replica.delete_log().await?;
        let completed = loader.complete().await;
        completed.map_err(failed("failed to complete snapshot"))
    };
    let replaced = replaced.await;
    let _ = loader.close().await;
    replaced?;
    let opened = Replica::open(env, None).await;
    let replica = opened.map_err(|error| error.unavailable("failed to initialize database"))?;
    tracing::info!(
        namespace = replica.env().namespace,
        shard = replica.env().shard,
        term = replica.term().number,
        snapshot_size = size,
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
