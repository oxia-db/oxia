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
use oxia_db::{Database, DbError, INVALID_TERM, SnapshotLoader};
use oxia_proto::replication::{SnapshotChunkView, SnapshotResponse};
use roble::Fs;

use super::Follower;
use crate::SplitRange;
use crate::env::ShardEnv;
use crate::error::ShardError;
use crate::message::Stream;
use crate::provider::ReplicationProvider;
use crate::state::{Changed, ShardRole, ShardState};
use crate::storage;
use crate::storage::log::Log;
use crate::storage::replica::Replica;
use oxia_stream::Requests;

/// Replaces the log and the database of the shard in `role` with the snapshot of `stream`, of the
/// leader of `term`, or of one that doesn't say it. The shard then follows the leader, which gets
/// the offset of the last entry that the snapshot holds. The member of a split child, whose range
/// is that of `split`, takes only this range of the snapshot, which is of the parent.
///
/// The snapshot loads beside the log and the database of the shard, whose role has ended: until it is whole, and
/// the one of the child, nothing that the shard has goes. An install that ends early, as the leader
/// is gone or as `ctx` is cancelled, leaves the shard fenced with all that it had. An election
/// counts on that: a member that answered with less than it acknowledged could cost the shard
/// entries that are committed. So does a split, which goes on without the parent once its children
/// tell its offsets: a member that told them with the records of the other child would keep those.
///
/// From then on, nothing waits for another server, and the snapshot takes the place of the log and
/// of the database at once ([`replace`]): a crash or a failure leaves the shard all that it
/// had, or the snapshot. After a failure, it goes on, fenced, with what is on disk, and with the
/// commit offset that its leaders told it.
///
/// # Errors
///
/// - [`ShardError::InvalidTerm`]: the snapshot isn't of the term of the shard.
/// - [`ShardError::Unavailable`]: the stream, the log, the database, or the files of the
///   snapshot failed.
pub(crate) async fn install<F: Fs + 'static, R: ReplicationProvider + 'static>(
    ctx: &CancellationToken,
    role: impl ShardRole<F, R>,
    term: i64,
    split: Option<SplitRange>,
    stream: Stream,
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
    let first = match first_chunk(ctx, role.replica(), &mut requests).await {
        Ok(Some(first)) => first,
        Ok(None) => return (Some(role.into()), Ok(())),
        Err(error) => return (Some(role.into()), Err(error)),
    };
    let (log, replica) = role.stop().await;
    let loaded = match load(ctx, &env, split.as_ref(), &first, &mut requests).await {
        Ok(loaded) => loaded,
        Err(error) => return (Some(ShardState::new(log, replica)), Err(error)),
    };
    let heard = log.heard_offset();
    let (log, replica) = match replace(log, replica, loaded).await {
        Ok(replaced) => replaced,
        Err(error) => {
            let recovered = storage::recover(env, heard).await;
            let recovered = recovered.map(|(log, replica)| ShardState::new(log, replica));
            return (recovered, Err(error));
        }
    };
    let response = SnapshotResponse {
        ack_offset: log.reader().applied_offset(),
        ..SnapshotResponse::default()
    };
    if replies.send(response.encode_to_vec()).await.is_err() {
        let error = ShardError::StreamEnded.unavailable("failed to send snapshot response");
        return (Some(ShardState::new(log, replica)), Err(error));
    }
    let follower = Follower::new(log, replica, split);
    follower.join();
    (Some(follower.into()), Ok(()))
}

/// The first chunk of a snapshot, if the leader sends one: the shard of `replica` stays as
/// it is until then.
async fn first_chunk<F: Fs, R>(
    ctx: &CancellationToken,
    replica: &Replica<F, R>,
    requests: &mut Requests,
) -> Result<Option<Bytes>, ShardError> {
    let first = next_chunk(ctx, requests, "failed to read first snapshot chunk");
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

/// A snapshot that is on disk, whole, beside the log and the database of the shard.
struct Loaded<F: Fs> {
    loader: SnapshotLoader<F>,
    /// The size of its files.
    size: usize,
}

/// Loads the snapshot whose first chunk is `first`, and whose others `requests` hold, and has it
/// keep the range of `split`, if any.
async fn load<F: Fs, R>(
    ctx: &CancellationToken,
    env: &ShardEnv<F, R>,
    split: Option<&SplitRange>,
    first: &Bytes,
    requests: &mut Requests,
) -> Result<Loaded<F>, ShardError> {
    let databases = &env.config.databases;
    let loader = databases.load_snapshot(&env.namespace, env.shard).await;
    let mut loader = loader.map_err(failed("failed to create snapshot loader"))?;
    let loaded = async {
        let size = load_chunks(ctx, env, &mut loader, first, requests).await?;
        let finished = loader.finish().await;
        finished.map_err(failed("failed to complete snapshot"))?;
        if let Some(split) = split {
            let now = env.now_millis();
            let filtered = databases.split_snapshot(&env.namespace, env.shard, split, now);
            let filtered = filtered.await;
            filtered.map_err(failed("failed to filter snapshot for split"))?;
        }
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

/// Closes `log` and `replica`, puts the snapshot that is `loaded`, whole, in the place of both, and
/// opens it: the open then starts a new log. Until the snapshot is there, the shard has all that it
/// had on disk, its log included. After a failure, it [recovers](storage::recover), with the one or
/// the other.
///
/// # Errors
///
/// [`ShardError::Unavailable`]: the database, the files of the snapshot, or the new log failed. A
/// failure of the former log doesn't count, as it goes.
async fn replace<F: Fs + 'static, R: 'static>(
    log: Log,
    replica: Replica<F, R>,
    loaded: Loaded<F>,
) -> Result<(Log, Replica<F, R>), ShardError> {
    let Loaded { mut loader, size } = loaded;
    let env = Rc::clone(replica.env());
    let db = replica.into_db().await;
    let _ = log.close().await;
    let installed = async {
        let closed = db.close().await;
        closed.map_err(failed("failed to close Database"))?;
        let completed = loader.complete().await;
        completed.map_err(failed("failed to complete snapshot"))
    };
    let installed = installed.await;
    let _ = loader.close().await;
    installed?;
    let opened = storage::open(Rc::clone(&env), None).await;
    let opened = opened.map_err(|error| error.unavailable("failed to initialize database"));
    let (log, replica) = opened?;
    tracing::info!(
        namespace = env.namespace,
        shard = env.shard,
        term = replica.term().number,
        snapshot_size = size,
        commit_offset = log.reader().quorum_commit_offset(),
        "Successfully installed snapshot"
    );
    Ok((log, replica))
}

async fn load_chunks<F: Fs, R>(
    ctx: &CancellationToken,
    env: &ShardEnv<F, R>,
    loader: &mut SnapshotLoader<F>,
    first: &Bytes,
    requests: &mut Requests,
) -> Result<usize, ShardError> {
    let mut size = load_chunk(env, loader, first).await?;
    while let Some(chunk) = next_chunk(ctx, requests, "failed to read snapshot chunk").await? {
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
    ctx: &CancellationToken,
    requests: &mut Requests,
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
