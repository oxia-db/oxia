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

use std::time::Duration;

use buffa::{Message, MessageView};
use bytes::Bytes;
use oxia_async::CancellationToken;
use oxia_db::{Database, DatabaseReader, DbError, SnapshotLoader};
use oxia_proto::replication::{SnapshotChunkView, SnapshotResponse};
use oxia_rt::timeout;
use oxia_stream::{Replies, Requests};
use roble::Fs;

use super::Follower;
use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::shard::CurrentState;
use crate::state::State;
use crate::state::state::check_stream_term;
use crate::state::{OpenFiles, Outcome, ShardState, now_millis};
use crate::{Shard, SplitRange};

/// How long the leader may take for the next chunk of a snapshot. An install holds up the other changes of the
/// shard, also the next stream and the next snapshot of a leader that gave up on this one, and a connection
/// that is dead is noticed only after two and a half minutes. A leader that is alive has a chunk of 1 MiB
/// there far sooner.
///
/// Before the first chunk the leader flushes its database. If that takes longer, this snapshot is lost, and
/// the next one finds it flushed.
const NEXT_CHUNK_TIMEOUT: Duration = Duration::from_secs(10);

/// The stream of a snapshot: its chunks, which wait for the leader no longer than `ctx` lasts, and the
/// reply to it.
#[derive(Debug)]
pub(crate) struct SnapshotStream {
    pub(crate) ctx: CancellationToken,
    pub(crate) requests: Requests,
    pub(crate) replies: Replies,
}

impl SnapshotStream {
    /// The next chunk, or none once the leader has sent them all. It may never come: it waits
    /// [so long](NEXT_CHUNK_TIMEOUT) at most, and no longer than the context lasts.
    async fn next_chunk(&mut self, context: &'static str) -> Result<Option<Bytes>, ShardError> {
        let next = timeout(NEXT_CHUNK_TIMEOUT, self.requests.next());
        match self.ctx.run_until_cancelled(next).await {
            Some(Ok(Ok(next))) => Ok(next),
            Some(Ok(Err(_)) | Err(_)) | None => Err(ShardError::StreamEnded.change_failed(context)),
        }
    }
}

/// Replaces the log and the database of the shard in `state` with the snapshot of `stream`, of the
/// leader of `term`, or of one that doesn't say it. The shard then follows the leader, which gets
/// the offset of the last entry that the snapshot holds. The member of a split child, whose range
/// is that of `split`, takes only this range of the snapshot, which is of the parent.
///
/// The snapshot loads beside the log and the database of the shard, whose state has ended: until it is
/// whole, and the one of the child, nothing that the shard has goes. An install that ends early, as the
/// leader is gone or as the context of `stream` is cancelled, leaves the shard fenced with all that it
/// had. An election counts on that: a member that answered with less than it acknowledged could cost
/// the shard entries that are committed. So does a split, which goes on without the parent once its
/// children tell its offsets: a member that told them with the records of the other child would keep
/// those.
///
/// From then on, nothing waits for another server, and the snapshot takes the place of the log and
/// of the database at once ([`replace`]): a crash or a failure leaves the shard all that it
/// had, or the snapshot. After a failure, it goes on, fenced, with what is on disk, and with the
/// commit offset that its leaders told it.
///
/// # Errors
///
/// - [`ShardError::TermInvalid`]: the snapshot isn't of the term of the shard.
/// - [`ShardError::ChangeFailed`]: the stream, the log, the database, or the files of the
///   snapshot failed.
pub(crate) async fn install<F: Fs + 'static, R: ReplicationProvider + 'static>(
    shard: &Shard<F, R>,
    state: ShardState<F, R>,
    term: i64,
    split: Option<SplitRange>,
    mut stream: SnapshotStream,
) -> Outcome<F, R, ()> {
    tracing::info!(
        namespace = shard.inner.namespace,
        shard = shard.inner.id,
        term = state.term(),
        "Installing snapshot..."
    );
    // Before the first chunk, which may never come: the leader of an earlier term may be gone
    if let Err(error) = check_stream_term(term, state.term()) {
        return state.refuse(error);
    }
    let first = match first_chunk(&state, &mut stream).await {
        Ok(Some(first)) => first,
        Ok(None) => return (CurrentState::Open(state), Ok(())),
        Err(error) => return state.refuse(error),
    };
    let files = state.stop().await;
    let loaded = match load(shard, split.as_ref(), &first, &mut stream).await {
        Ok(loaded) => loaded,
        Err(error) => {
            return (
                CurrentState::Open(ShardState::new(shard, files)),
                Err(error),
            );
        }
    };
    let heard = files.2.heard();
    let files = match replace(shard, files, loaded).await {
        Ok(replaced) => replaced,
        Err(error) => {
            return (ShardState::recover(shard, heard).await, Err(error));
        }
    };
    let response = SnapshotResponse {
        ack_offset: files.0.applied_offset(),
        ..SnapshotResponse::default()
    };
    if stream.replies.send(response.encode_to_vec()).await.is_err() {
        let error = ShardError::StreamEnded.change_failed("failed to send snapshot response");
        return (
            CurrentState::Open(ShardState::new(shard, files)),
            Err(error),
        );
    }
    let follower = Follower::new(shard, files, split, true);
    (CurrentState::Open(follower.into()), Ok(()))
}

/// The first chunk of a snapshot, if the leader sends one: the shard, which is in `state`, stays
/// as it is until then.
async fn first_chunk<F: Fs + 'static, R: ReplicationProvider + 'static>(
    state: &ShardState<F, R>,
    stream: &mut SnapshotStream,
) -> Result<Option<Bytes>, ShardError> {
    let first = stream.next_chunk("failed to read first snapshot chunk");
    let Some(first) = first.await? else {
        return Ok(None);
    };
    let chunk = SnapshotChunkView::decode_view(&first).map_err(ShardError::MessageInvalid)?;
    check_stream_term(chunk.term, state.term())?;
    Ok(Some(first))
}

/// A snapshot that is on disk, whole, beside the log and the database of the shard.
struct Loaded<F: Fs> {
    loader: SnapshotLoader<F>,
    /// The size of its files.
    size: usize,
}

/// Loads the snapshot whose first chunk is `first`, and whose others `stream` holds, and has it
/// keep the range of `split`, if any.
async fn load<F: Fs + 'static, R: ReplicationProvider + 'static>(
    shard: &Shard<F, R>,
    split: Option<&SplitRange>,
    first: &Bytes,
    stream: &mut SnapshotStream,
) -> Result<Loaded<F>, ShardError> {
    let databases = &shard.inner.config.databases;
    let loader = databases
        .load_snapshot(&shard.inner.namespace, shard.inner.id)
        .await;
    let mut loader = loader.map_err(failed("failed to create snapshot loader"))?;
    let loaded = async {
        let mut size = load_chunk(shard, &mut loader, first).await?;
        while let Some(chunk) = stream.next_chunk("failed to read snapshot chunk").await? {
            size += load_chunk(shard, &mut loader, &chunk).await?;
        }
        let finished = loader.finish().await;
        finished.map_err(failed("failed to complete snapshot"))?;
        if let Some(split) = split {
            let opened = databases.open_snapshot(&shard.inner.namespace, shard.inner.id, &loader);
            let mut db = opened.await.map_err(failed("failed to open snapshot"))?;
            let filtered = db.keep_range(split, now_millis()).await;
            let closed = db.close().await;
            let filtered = filtered.and(closed);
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

/// Closes `files`, puts the snapshot that is `loaded`, whole, in the place of both, and
/// opens it: the open then starts a new log. Until the snapshot is there, the shard has all that it
/// had on disk, its log included. After a failure, it [recovers](ShardState::recover), with the one or
/// the other.
///
/// # Errors
///
/// [`ShardError::ChangeFailed`]: the database, the files of the snapshot, or the new log failed. A
/// failure of the former log doesn't count, as it goes.
async fn replace<F: Fs + 'static, R: ReplicationProvider + 'static>(
    shard: &Shard<F, R>,
    files: OpenFiles<F>,
    loaded: Loaded<F>,
) -> Result<OpenFiles<F>, ShardError> {
    let Loaded { mut loader, size } = loaded;
    let (log, db, _) = files;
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
    let opened = shard.open_files(None).await;
    let opened = opened.map_err(|error| error.change_failed("failed to initialize database"));
    let (log, db, commit) = opened?;
    tracing::info!(
        namespace = shard.inner.namespace,
        shard = shard.inner.id,
        term = db.reader().term().number,
        snapshot_size = size,
        commit_offset = commit.committed().get(),
        "Successfully installed snapshot"
    );
    Ok((log, db, commit))
}

async fn load_chunk<F: Fs + 'static, R: ReplicationProvider + 'static>(
    shard: &Shard<F, R>,
    loader: &mut SnapshotLoader<F>,
    chunk: &Bytes,
) -> Result<usize, ShardError> {
    let chunk = SnapshotChunkView::decode_view(chunk).map_err(ShardError::MessageInvalid)?;
    let name = String::from_utf8_lossy(chunk.name);
    tracing::info!(
        namespace = shard.inner.namespace,
        shard = shard.inner.id,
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

/// An error of the database, which failed `context`.
fn failed(context: &'static str) -> impl Fn(DbError) -> ShardError {
    move |error| ShardError::from(error).change_failed(context)
}
