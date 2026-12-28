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
use oxia_ds_db::{Database, DatabaseReader, DbError, INVALID_TERM, SnapshotLoader};
use oxia_proto::replication::{SnapshotChunkView, SnapshotResponse};
use oxia_stream::{Replies, Requests};
use roble::Fs;

use super::Follower;
use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::state::storage::Storage;
use crate::state::{ShardState, now_millis};
use crate::traits::ShardLifecycle;
use crate::{Role, Shard, ShardControl, SplitRange};

/// Replaces the log and the database of `shard` with the snapshot that the leader of `term` sends, or one that
/// doesn't say it, as long as the shard is open. The shard then follows the leader, which gets
/// the offset of the last entry that the snapshot holds. The member of a split child, whose range
/// is that of `split`, takes only this range of the snapshot, which is of the parent.
///
/// The snapshot loads beside the shard, which goes on, and takes other changes: a leader can take its time for a
/// chunk, or be gone. Only once it is whole, and the one of the child, it takes the `control` of the shard, as
/// each change does, is [checked](check_snapshot) against what the shard is by then, and takes the place of the
/// log and of the database.
///
/// An install that ends before that leaves the shard with all that it had. An election counts on that: a member
/// that answered with less than it acknowledged could cost the shard entries that are committed. So does a
/// split, which goes on without the parent once its children tell its offsets: a member that told them with the
/// records of the other child would keep those.
///
/// # Errors
///
/// - [`ShardError::TermInvalid`]: the snapshot isn't of the term of the shard.
/// - [`ShardError::StreamAlreadyOpen`]: a stream of the leader is open.
/// - [`ShardError::StreamEnded`]: a leader that doesn't say its term isn't the one of the shard any more.
/// - [`ShardError::SnapshotOutdated`]: the shard has gone past the snapshot.
/// - [`ShardError::ChangeFailed`]: the stream, the log, the database, or the files of the
///   snapshot failed.
/// - [`ShardError::Closed`]: the shard is closed, or deleted.
pub(crate) async fn install<F: Fs + 'static, R: ReplicationProvider + 'static>(
    shard: &Shard<F, R>,
    term: i64,
    split: Option<SplitRange>,
    mut requests: Requests,
    replies: Replies,
) -> Result<(), ShardError> {
    let ctx = shard.inner.tasks.ctx();
    let came = shard.inner.state.borrow().clone();
    let (came, split) = {
        // The shard opens first: that removes every snapshot that it finds
        let control = ctx.run_until_cancelled(shard.inner.control.lock()).await;
        let _control = control.ok_or(ShardError::Closed)?;
        shard.check_same_leader(term, came.as_deref())?;
        let state = shard.state(None).await?;
        // Before the first chunk, which may never come: the leader of an earlier term may be gone
        let current = check_leader(&state, term)?.cloned();
        (state, split.or(current))
    };
    tracing::info!(
        namespace = shard.inner.namespace,
        shard = shard.inner.id,
        term = came.term(),
        "Installing snapshot..."
    );
    let first = next_chunk(ctx, &mut requests, "failed to read first snapshot chunk");
    let Some(first) = first.await? else {
        return Ok(());
    };
    let chunk = SnapshotChunkView::decode_view(&first).map_err(ShardError::MessageInvalid)?;
    let chunk_term = chunk.term;
    check_leader(&came, chunk_term)?;
    let databases = &shard.inner.config.databases;
    let loader = databases
        .load_snapshot(&shard.inner.namespace, shard.inner.id)
        .await;
    let mut loader = loader.map_err(failed("failed to create snapshot loader"))?;
    let installed = async {
        let loaded = load(shard, ctx, &mut loader, split, first, &mut requests).await?;
        let control = ctx.run_until_cancelled(shard.inner.control.lock()).await;
        let _control = control.ok_or(ShardError::Closed)?;
        let state = shard.state(None).await?;
        shard.check_same_leader(term, Some(&came))?;
        check_leader(&state, term)?;
        let split = check_leader(&state, chunk_term)?;
        check_snapshot(&state, &came, split, &loaded).await?;
        // The shard may have removed its files, as it opened again since
        let is_whole = loader.finish().await;
        is_whole.map_err(failed("failed to complete snapshot"))?;
        take_place(shard, &state, &mut loader, loaded).await
    };
    let installed = installed.await;
    // With the files that it wrote, unless they are the database now
    let _ = loader.close().await;
    let response = SnapshotResponse {
        ack_offset: installed?,
        ..SnapshotResponse::default()
    };
    let replied = replies.send(response.encode_to_vec());
    match ctx.run_until_cancelled(replied).await {
        Some(Ok(())) => Ok(()),
        _ => Err(ShardError::StreamEnded.change_failed("failed to send snapshot response")),
    }
}

/// The next chunk, or none once the leader has sent them all. It may never come: it waits no longer than `ctx`
/// lasts, or the connection of the leader.
async fn next_chunk(
    ctx: &CancellationToken,
    requests: &mut Requests,
    context: &'static str,
) -> Result<Option<Bytes>, ShardError> {
    match ctx.run_until_cancelled(requests.next()).await {
        Some(Ok(next)) => Ok(next),
        Some(Err(_)) | None => Err(ShardError::StreamEnded.change_failed(context)),
    }
}

/// A snapshot that is on disk, whole, beside the log and the database of the shard.
struct Loaded {
    /// The offset of the last entry that it holds.
    applied_offset: i64,
    /// The range that it has, of the split child.
    split: Option<SplitRange>,
    /// The size of its files.
    size: usize,
}

/// Has `loader` load the snapshot whose first chunk is `first`, and whose others come from `requests`, and
/// keeps the range of `split` of it, if any.
async fn load<F: Fs + 'static, R: ReplicationProvider + 'static>(
    shard: &Shard<F, R>,
    ctx: &CancellationToken,
    loader: &mut SnapshotLoader<F>,
    split: Option<SplitRange>,
    first: Bytes,
    requests: &mut Requests,
) -> Result<Loaded, ShardError> {
    let mut size = load_chunk(shard, loader, &first).await?;
    while let Some(chunk) = next_chunk(ctx, requests, "failed to read snapshot chunk").await? {
        size += load_chunk(shard, loader, &chunk).await?;
    }
    let is_whole = loader.finish().await;
    is_whole.map_err(failed("failed to complete snapshot"))?;
    let databases = &shard.inner.config.databases;
    let opened = databases.open_snapshot(&shard.inner.namespace, shard.inner.id, loader);
    let mut db = opened.await.map_err(failed("failed to open snapshot"))?;
    let filtered = match &split {
        Some(split) => db.keep_range(split, now_millis()).await,
        None => Ok(()),
    };
    let applied_offset = db.reader().applied_offset();
    let closed = db.close().await;
    filtered.map_err(failed("failed to filter snapshot for split"))?;
    closed.map_err(failed("failed to open snapshot"))?;
    Ok(Loaded {
        applied_offset,
        split,
        size,
    })
}

/// Checks that `term`, of the leader of a snapshot, is the one of the shard, which is in `state`, and that no
/// stream is open. Returns the range of the split child that the member observes the parent for, if it does.
fn check_leader<F: Fs + 'static, R: ReplicationProvider + 'static>(
    state: &ShardState<F, R>,
    term: i64,
) -> Result<Option<&SplitRange>, ShardError> {
    let split = match state {
        ShardState::Follower(follower) if follower.is_streaming() => {
            return Err(ShardError::StreamAlreadyOpen);
        }
        ShardState::Follower(follower) => follower.split.as_ref(),
        _ => None,
    };
    // A member without a term takes any
    let current = state.term();
    if ![term, current].contains(&INVALID_TERM) && term != current {
        return Err(ShardError::TermInvalid { term, current });
    }
    Ok(split)
}

/// Checks that the shard, which is in `state`, and has the range of `split`, if any, loses nothing by the
/// snapshot that is `loaded`, which can be late: its leader gave up on it, and sent another since, or entries,
/// which the member acknowledged. So the term alone doesn't tell. `came` is the state that it came to.
///
/// The leader counts on what the member applied, and on what it acknowledged in the term, which can be entries of
/// an earlier one too. So the member keeps the entries past the snapshot if the last is of the term, if it follows
/// the leader, as it then has nothing else, or if the shard has changed since. Others are of before the term, and
/// may go.
async fn check_snapshot<F: Fs + 'static, R: ReplicationProvider + 'static>(
    state: &Rc<ShardState<F, R>>,
    came: &Rc<ShardState<F, R>>,
    split: Option<&SplitRange>,
    loaded: &Loaded,
) -> Result<(), ShardError> {
    let (log, offset) = (state.log(), loaded.applied_offset);
    let last = log.last_entry_id().await?;
    let has_changed = !Rc::ptr_eq(state, came);
    let is_of_leader = last.term == state.term() || state.role() == Role::Follower || has_changed;
    let is_past = last.offset > offset && is_of_leader;
    // A stream since, for a child of the parent: the snapshot has the records of the other child
    let has_range = split.is_none() || split == loaded.split.as_ref();
    // A term has one leader: this one doesn't give way to a snapshot
    let leads = matches!(&**state, ShardState::Leader(_));
    if leads || is_past || log.applied_offset() > offset || !has_range {
        return Err(ShardError::SnapshotOutdated { offset });
    }
    Ok(())
}

/// Stops `state`, and puts the snapshot that is `loaded`, whole, in the place of its log and of its database.
/// Returns the offset of the last entry that the shard then has. After a failure, the shard goes on, fenced,
/// with what is on disk, all that it had or the snapshot, and with the commit offset that its leaders told it.
///
/// # Errors
///
/// [`ShardError::ChangeFailed`]: the database, the files of the snapshot, or the new log failed.
async fn take_place<F: Fs + 'static, R: ReplicationProvider + 'static>(
    shard: &Shard<F, R>,
    state: &ShardState<F, R>,
    loader: &mut SnapshotLoader<F>,
    loaded: Loaded,
) -> Result<i64, ShardError> {
    let storage = state.close().await?;
    let heard = storage.commit.heard();
    let storage = match replace(shard, storage, loader).await {
        Ok(replaced) => replaced,
        Err(error) => {
            shard.recover(heard).await;
            return Err(error);
        }
    };
    let ack_offset = storage.log.applied_offset();
    tracing::info!(
        namespace = shard.inner.namespace,
        shard = shard.inner.id,
        term = storage.db.reader().term().number,
        snapshot_size = loaded.size,
        commit_offset = ack_offset,
        "Successfully installed snapshot"
    );
    let follower = Follower::new(shard, storage, loaded.split, true, None);
    shard.become_follower(follower);
    Ok(ack_offset)
}

/// Closes `storage`, puts the snapshot of `loader` in its place, at once, and opens that: the open then starts a
/// new log. Until the snapshot is there, the shard has all that it had on disk, its log included.
async fn replace<F: Fs + 'static, R: ReplicationProvider + 'static>(
    shard: &Shard<F, R>,
    storage: Storage<F>,
    loader: &mut SnapshotLoader<F>,
) -> Result<Storage<F>, ShardError> {
    let Storage { log, db, .. } = storage;
    // A failure of the log doesn't count, as it goes
    let _ = log.close().await;
    let closed = db.close().await;
    closed.map_err(failed("failed to close Database"))?;
    let completed = loader.complete().await;
    completed.map_err(failed("failed to complete snapshot"))?;
    let opened = Storage::open(shard, None).await;
    opened.map_err(|error| error.change_failed("failed to initialize database"))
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
