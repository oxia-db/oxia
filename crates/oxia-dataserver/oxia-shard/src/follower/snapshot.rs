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
use oxia_db::{DbError, INVALID_TERM, SnapshotLoader};
use oxia_proto::replication::{SnapshotChunkView, SnapshotResponse};
use roble::Fs;

use super::Follower;
use crate::SplitRange;
use crate::error::ShardError;
use crate::files::Files;
use crate::replica::Replica;
use crate::replication::{ReplicationProvider, Requests, Stream};
use crate::shard::{Changed, ShardEnv, ShardRole, ShardState};

/// Replaces the log and the database of the shard in `role` with the snapshot of `stream`, of the
/// leader of `term`, or of one that doesn't say it. The shard then follows the leader, which gets
/// the offset of the last entry that the snapshot holds. The member of a split child, whose range
/// is that of `split`, takes only this range of the snapshot, which is of the parent.
///
/// The snapshot loads beside the files of the shard, whose role has ended: until it is whole, and
/// the one of the child, nothing that the shard has goes. An install that ends early, as the leader
/// is gone or as `ctx` is cancelled, leaves the shard fenced with all that it had. An election
/// counts on that: a member that answered with less than it acknowledged could cost the shard
/// entries that are committed. So does a split, which goes on without the parent once its children
/// tell its offsets: a member that told them with the records of the other child would keep those.
///
/// From then on, nothing waits for another server, and the snapshot takes the place of the log and
/// of the database at once ([`Files::install`]): a crash or a failure leaves the shard all that it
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
    let files = role.stop().await;
    let loaded = match load(ctx, &env, split.as_ref(), &first, &mut requests).await {
        Ok(loaded) => loaded,
        Err(error) => return (Some(files.into()), Err(error)),
    };
    let heard = files.log.heard_offset();
    let files = match replace(files, loaded).await {
        Ok(files) => files,
        Err(error) => {
            let recovered = Files::recover(env, heard).await;
            return (recovered.map(ShardState::from), Err(error));
        }
    };
    let response = SnapshotResponse {
        ack_offset: files.log.reader().applied_offset(),
        ..SnapshotResponse::default()
    };
    if replies.send(response.encode_to_vec()).await.is_err() {
        let error = ShardError::StreamEnded.unavailable("failed to send snapshot response");
        return (Some(files.into()), Err(error));
    }
    let follower = Follower::new(files, split);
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

/// A snapshot that is on disk, whole, beside the files of the shard.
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

/// Puts the snapshot that is `loaded` in the place of `files`, and opens it.
async fn replace<F: Fs + 'static, R: 'static>(
    files: Files<F, R>,
    loaded: Loaded<F>,
) -> Result<Files<F, R>, ShardError> {
    let Loaded { loader, size } = loaded;
    let files = files.install(loader).await?;
    let env = files.replica.env();
    tracing::info!(
        namespace = env.namespace,
        shard = env.shard,
        term = files.replica.term().number,
        snapshot_size = size,
        commit_offset = files.log.reader().quorum_commit_offset(),
        "Successfully installed snapshot"
    );
    Ok(files)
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
