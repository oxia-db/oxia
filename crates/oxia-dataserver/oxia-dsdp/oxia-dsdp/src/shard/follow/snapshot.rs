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
use oxia_db::kvstore::SnapshotLoader;
use oxia_db::{Db, DbError, DeferredSplitFilter, INVALID_TERM, SplitFilter, filter_db_for_split};
use oxia_dsapi::stream::{Replies, Requests};
use oxia_proto::replication::{Feature, SnapshotChunkView, SnapshotResponse};
use roble::Fs;

use super::Follower;
use crate::error::ShardError;
use crate::rpc::rpc_provider::ReplicationRpc;
use crate::shard::replica::Stream;
use crate::shard::storage::delete_log;
use crate::shard::term::SplitRange;
use crate::shard::{Change, ShardEnv, ShardRole, Stopped, Storage};

/// Replaces the log and the database of the shard in `role` with the snapshot of `stream`,
/// whose records outside the range of `split`, if any, go. The shard then follows the
/// leader, which gets the offset of the last entry that the snapshot holds.
///
/// The log goes at the first chunk, and the database once the last one is on disk. If the
/// install fails, the shard goes on, fenced, with the database that is on disk: its own
/// until then, whole.
///
/// # Errors
///
/// - [`ShardError::InvalidTerm`]: the snapshot isn't of the term of the shard.
/// - [`ShardError::Unavailable`]: the stream, the log, the database, or the files of the
///   snapshot failed.
pub(in crate::shard) async fn install<F: Fs + 'static, R: ReplicationRpc + 'static>(
    role: impl ShardRole<F, R>,
    split: Option<SplitRange>,
    stream: Stream,
) -> Change<F, R, ()> {
    let Stream {
        mut requests,
        replies,
    } = stream;
    let env = Rc::clone(&role.storage().env);
    tracing::info!(
        namespace = env.namespace,
        shard = env.shard,
        term = role.storage().term,
        "Installing snapshot..."
    );
    let first = match first_chunk(role.storage(), &mut requests).await {
        Ok(Some(first)) => first,
        Ok(None) => return (Some(role.into()), Ok(())),
        Err(error) => return (Some(role.into()), Err(error)),
    };
    let stopped = role.stop().await;
    let replaced = replace(stopped.storage, &first, &mut requests).await;
    let storage = match replaced {
        Ok(storage) => storage,
        Err(error) => {
            let storage = Storage::recover(env).await;
            let shard = storage.map(|storage| Stopped::opened(storage).into_shard());
            return (shard, Err(error));
        }
    };
    let taken = take(&storage, split.as_ref(), &replies).await;
    let stopped = Stopped::opened(storage);
    if let Err(error) = taken {
        return (Some(stopped.into_shard()), Err(error));
    }
    let follower = Follower::new(stopped, split);
    follower.join();
    (Some(follower.into()), Ok(()))
}

/// The first chunk of a snapshot, if the leader sends one: the shard of `storage` stays as
/// it is until then.
async fn first_chunk<F: Fs, R>(
    storage: &Storage<F, R>,
    requests: &mut Requests,
) -> Result<Option<Bytes>, ShardError> {
    let (env, term) = (&storage.env, storage.term);
    let first = next_chunk(env, requests, "failed to read first snapshot chunk");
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

/// Removes the log and the database of `storage`, and opens those of the snapshot.
async fn replace<F: Fs + 'static, R>(
    storage: Storage<F, R>,
    first: &Bytes,
    requests: &mut Requests,
) -> Result<Storage<F, R>, ShardError> {
    let Storage { env, log, sm, .. } = storage;
    let deleted = delete_log(&env, log).await;
    // Closed in any case: what is on disk opens again
    let closed = sm.close().await;
    deleted.map_err(|error| ShardError::from(error).unavailable("failed to delete WAL"))?;
    closed.map_err(failed("failed to close Database"))?;
    let loader = env
        .kv_factory
        .new_snapshot_loader(&env.namespace, env.shard)
        .await;
    let mut loader = loader.map_err(failed("failed to create snapshot loader"))?;
    let loaded = async {
        let size = load_chunks(&env, &mut loader, first, requests).await?;
        let completed = loader.complete().await;
        completed.map_err(failed("failed to complete snapshot"))?;
        Ok::<_, ShardError>(size)
    };
    let loaded = loaded.await;
    let _ = loader.close().await;
    let snapshot_size = loaded?;
    let opened = Storage::open(env, None).await;
    let storage = opened.map_err(|error| error.unavailable("failed to initialize database"))?;
    tracing::info!(
        namespace = storage.env.namespace,
        shard = storage.env.shard,
        term = storage.term,
        snapshot_size,
        commit_offset = storage.watches.commit_offset(),
        "Successfully installed snapshot"
    );
    Ok(storage)
}

/// Keeps only the records of the range of `split`, if any, and tells the leader what the
/// snapshot holds.
async fn take<F: Fs + 'static, R>(
    storage: &Storage<F, R>,
    split: Option<&SplitRange>,
    replies: &Replies,
) -> Result<(), ShardError> {
    if let Some(split) = split {
        let filtered = filter_split_snapshot(storage, split).await;
        filtered.map_err(failed("failed to filter snapshot for split"))?;
    }
    let response = SnapshotResponse {
        ack_offset: storage.watches.applied_offset(),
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
) -> Result<usize, ShardError> {
    let mut size = load_chunk(env, loader, first).await?;
    while let Some(chunk) = next_chunk(env, requests, "failed to read snapshot chunk").await? {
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

async fn filter_split_snapshot<F: Fs, R>(
    storage: &Storage<F, R>,
    split: &SplitRange,
) -> Result<(), DbError> {
    let (db, now): (&Db<F>, _) = (&storage.sm, storage.env.now_millis());
    let (hash_range, parent_term) = (&split.hash_range, storage.term);
    let deferred = Some(Feature::FEATURE_SPLIT_DEFERRED_FILTER);
    let features = &storage.options.features;
    if features.iter().any(|f| f.as_known() == deferred) {
        let filter = DeferredSplitFilter {
            min_hash: hash_range.min,
            max_hash: hash_range.max,
            parent_term,
            cursor: Vec::new(),
        };
        let parent_hash_range = split.parent_hash_range.as_ref();
        return db
            .set_deferred_split_filter(filter, parent_hash_range, now)
            .await;
    }
    filter_db_for_split(db.raw_kv(), hash_range).await?;
    db.reset_checksum();
    let filter = SplitFilter {
        min_hash: hash_range.min,
        max_hash: hash_range.max,
        parent_term,
    };
    db.set_split_filter(filter, now).await
}

/// The next chunk of a snapshot, or none once the leader has sent them all. The shard may
/// close before it comes.
async fn next_chunk<F: Fs, R>(
    env: &ShardEnv<F, R>,
    requests: &mut Requests,
    context: &'static str,
) -> Result<Option<Bytes>, ShardError> {
    match env.ctx.run_until_cancelled(requests.next()).await {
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
