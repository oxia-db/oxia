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

use buffa::MessageView;
use oxia_ds_db::{Database, DatabaseReader, INVALID_TERM, SnapshotLoader};
use oxia_proto::replication::SnapshotChunkView;
use oxia_stream::Requests;
use roble::Fs;

use super::Follower;
use crate::error::ShardError;
use crate::shard::Storage;
use crate::state::{ShardState, ShardStateInner, check_term};
use crate::transport::ReplicationProvider;
use crate::{Shard, ShardLifecycle, SplitRange};

/// A snapshot that is on disk, whole, beside the log and the database of the shard.
pub(crate) struct Loaded<F: Fs + 'static, R: ReplicationProvider + 'static> {
    /// It has the files, and is to be closed whatever becomes of them.
    pub(crate) loader: SnapshotLoader<F>,
    /// The state of the shard as the snapshot came.
    came: ShardState<F, R>,
    /// The range that it has, of the split child.
    split: Option<SplitRange>,
    /// The offset of the last entry that it holds.
    applied_offset: i64,
    /// The size of its files.
    size: usize,
}

/// Loads the snapshot that the leader of `term` sends to `shard`, or none if it sends no chunk. The member of a
/// split child, whose range is that of `split`, takes only this range of the snapshot, which is of the parent.
///
/// The snapshot loads beside the shard, which goes on, and takes other changes: a leader can take its time for a
/// chunk, or be gone. It has files from the start, before the first chunk, and takes no longer than the shard
/// is open. Once it is whole, and the one of the child, a change has it [take the place](swap) of the log and
/// of the database.
///
/// An install that ends before that leaves the shard with all that it had. An election counts on that: a member
/// that answered with less than it acknowledged could cost the shard entries that are committed. So does a
/// split, which goes on without the parent once its children tell its offsets: a member that told them with the
/// records of the other child would keep those.
///
/// # Errors
///
/// - [`ShardError::TermInvalid`]: the leader isn't the one of the term of the shard, or a chunk is of another.
/// - [`ShardError::StreamAlreadyOpen`]: a stream of the leader is open.
/// - [`ShardError::ChangeFailed`]: the stream, or the files of the snapshot failed.
/// - [`ShardError::Closed`]: the shard is closed, or deleted.
pub(crate) async fn load<F: Fs + 'static, R: ReplicationProvider + 'static>(
    shard: &Shard<F, R>,
    term: i64,
    split: Option<SplitRange>,
    mut requests: Requests,
) -> Result<Option<Loaded<F, R>>, ShardError> {
    let (namespace, id) = (&shard.inner.context.namespace, shard.inner.context.id);
    let databases = &shard.inner.context.config.databases;
    let ctx = shard.inner.tasks.ctx();
    let (came, split) = {
        // The shard opens first: that removes every snapshot that it finds
        let _control = shard.inner.control.lock().await;
        let state = shard.state(None).await?;
        // Before the first chunk, which may never come: the leader of an earlier term may be gone
        let current = check_leader(&state, term)?.cloned();
        (state, split.or(current))
    };
    tracing::info!(
        namespace,
        shard = id,
        term = came.term(),
        "Installing snapshot..."
    );
    let loader = databases.load_snapshot(namespace, id).await;
    let mut loader = loader.map_err(|error| {
        ShardError::from(error).change_failed("failed to create snapshot loader")
    })?;
    let loaded = async {
        let (mut has_chunks, mut size) = (false, 0);
        loop {
            // It may never come: this waits no longer than the shard is open, or the connection of the leader
            let chunk = match ctx.run_until_cancelled(requests.next()).await {
                Some(Ok(Some(chunk))) => chunk,
                Some(Ok(None)) => break,
                Some(Err(_)) | None => {
                    let ended = ShardError::StreamEnded;
                    return Err(ended.change_failed("failed to read snapshot chunk"));
                }
            };
            let chunk =
                SnapshotChunkView::decode_view(&chunk).map_err(ShardError::MessageInvalid)?;
            // A member without a term takes any
            if came.term() != INVALID_TERM {
                check_term(chunk.term, term)?;
            }
            let name = String::from_utf8_lossy(chunk.name);
            tracing::info!(
                namespace,
                shard = id,
                chunk_name = %name,
                chunk_size = chunk.content.len(),
                chunk_progress = format!("{}/{}", chunk.chunk_index, chunk.chunk_count),
                "Applying snapshot chunk"
            );
            let added =
                loader.add_chunk(&name, chunk.chunk_index, chunk.chunk_count, chunk.content);
            added.await.map_err(|error| {
                ShardError::from(error).change_failed("failed to add snapshot chunk")
            })?;
            has_chunks = true;
            size += chunk.content.len();
        }
        if !has_chunks {
            return Ok(None);
        }
        let is_whole = loader.finish().await;
        is_whole.map_err(|error| {
            ShardError::from(error).change_failed("failed to complete snapshot")
        })?;
        let db = databases.open_snapshot(namespace, id, &loader).await;
        let mut db =
            db.map_err(|error| ShardError::from(error).change_failed("failed to open snapshot"))?;
        let filtered = match &split {
            Some(split) => db.keep_range(split, oxia_rt::now_millis()).await,
            None => Ok(()),
        };
        let applied_offset = db.reader().applied_offset();
        let closed = db.close().await;
        filtered.map_err(|error| {
            ShardError::from(error).change_failed("failed to filter snapshot for split")
        })?;
        closed.map_err(|error| ShardError::from(error).change_failed("failed to open snapshot"))?;
        Ok(Some((applied_offset, size)))
    };
    match loaded.await {
        Ok(Some((applied_offset, size))) => Ok(Some(Loaded {
            loader,
            came,
            split,
            applied_offset,
            size,
        })),
        nothing => {
            let _ = loader.close().await;
            nothing.map(|_| None)
        }
    }
}

/// Puts the snapshot that is `loaded`, of the leader of `term`, in the place of the log and of the database of
/// `shard`, which is in `state`, for the change that has the control. The shard then follows the leader. Returns
/// the offset of the snapshot, for the leader to go on from, also if the shard holds more already, of this leader or
/// applied, and stays as it is. After a failure, the shard goes on, fenced, with what is on disk, all
/// that it had or the snapshot, and with the commit offset that its leaders told it.
///
/// # Errors
///
/// - [`ShardError::TermInvalid`]: the leader isn't the one of the term of the shard any more.
/// - [`ShardError::StreamAlreadyOpen`]: a stream of the leader is open.
/// - [`ShardError::SnapshotOutdated`]: the shard has gone past the snapshot, with entries that the leader may not
///   have, or leads the term.
/// - [`ShardError::ChangeFailed`]: the database, the files of the snapshot, or the new log failed.
pub(crate) async fn swap<F: Fs + 'static, R: ReplicationProvider + 'static>(
    shard: &Shard<F, R>,
    state: &ShardState<F, R>,
    term: i64,
    loaded: &mut Loaded<F, R>,
) -> Result<i64, ShardError> {
    let split = check_leader(state, term)?;
    // The shard loses nothing by the snapshot, which can be late: its leader gave up on it, and sent another
    // since, or entries, which the member acknowledged. So the term alone doesn't tell.
    //
    // The leader counts on what the member applied, and on what it acknowledged in the term, which can be entries
    // of an earlier one too. So the member keeps the entries past the snapshot if the last is of the term, if it
    // has followed the leader, as it then has nothing else, or if the shard has changed since. Others are of before the
    // term, and may go.
    //
    // What a member without a term has counts for nobody, and it takes no stream: it needs the snapshot, whatever
    // that holds. No such member has applied anything, as the term is on disk before the first entry
    let log = state.log().ok_or(ShardError::NotMember)?;
    let offset = loaded.applied_offset;
    let last = log.last_entry_id().await?;
    // A stream since, for a child of the parent: the snapshot has the records of the other child
    let has_range = split.is_none() || split == loaded.split.as_ref();
    // A term has one leader: this one doesn't give way to a snapshot
    let leads = matches!(&**state, ShardStateInner::Leader(_));
    let has_term = state.term() != INVALID_TERM;
    let is_applied = has_term && log.applied_offset() > offset;
    let is_past = has_term && last.offset > offset || is_applied;
    let is_of_leader = last.term == state.term() || state.followed().is_some();
    // Then all of it is committed, and the leader has it, though it may not know yet that it is committed
    let is_all_applied = last.offset <= log.applied_offset();
    if !leads && is_past && (is_of_leader || is_all_applied) && loaded.split.is_none() {
        // It has all of the snapshot already, and nothing that the leader doesn't have. Refused, the leader would
        // send another until it has applied more, which may take this very member. So the answer is that of an
        // install. It says nothing of the entries past the snapshot, which the leader sends again, and gets the
        // acks of
        //
        // Not for a split child, whose range the install records
        tracing::info!(
            namespace = shard.inner.context.namespace,
            shard = shard.inner.context.id,
            term,
            snapshot_offset = offset,
            head_offset = last.offset,
            "Kept the log and the database, which hold more than the snapshot"
        );
        return Ok(offset);
    }
    let has_changed = !state.is_same(&loaded.came);
    let keeps_entries = last.offset > offset && (is_of_leader || has_changed);
    // A member whose log goes on past what it applied never needs a snapshot that holds less than that. What it
    // applied is committed, so the leader has it, and sends a snapshot without a truncation before only once it
    // has trimmed or applied that itself (`Quorum::agree`): that snapshot holds it too. One that holds less is late
    if leads || keeps_entries || is_applied || !has_range {
        return Err(ShardError::SnapshotOutdated { offset });
    }
    // The shard may have removed its files, as it opened again since
    let is_whole = loaded.loader.finish().await;
    is_whole
        .map_err(|error| ShardError::from(error).change_failed("failed to complete snapshot"))?;

    let context = &shard.inner.context;
    let Storage { log, db, commit } = state.close().await?;
    // Until the snapshot is there, the shard has all that it had on disk, its log included. The open then starts
    // a new log
    let replaced = async {
        // A failure of the log doesn't count, as it goes
        let _ = log.close().await;
        let closed = db.close().await;
        closed
            .map_err(|error| ShardError::from(error).change_failed("failed to close Database"))?;
        let completed = loaded.loader.complete().await;
        completed.map_err(|error| {
            ShardError::from(error).change_failed("failed to complete snapshot")
        })?;
        let opened = context.open_storage(None).await;
        opened.map_err(|error| error.change_failed("failed to initialize database"))
    };
    let storage = match replaced.await {
        Ok(storage) => storage,
        Err(error) => {
            let next = context.recover(commit.heard(), state.followed()).await;
            shard.change_state(next);
            return Err(error);
        }
    };
    let ack_offset = storage.log.applied_offset();
    tracing::info!(
        namespace = shard.inner.context.namespace,
        shard = shard.inner.context.id,
        term = storage.db.reader().term().number,
        snapshot_size = loaded.size,
        commit_offset = ack_offset,
        "Successfully installed snapshot"
    );
    let split = loaded.split.take();
    shard.change_state(Follower::new(context, storage, split, true, None).into());
    Ok(ack_offset)
}

/// Checks that `term`, of the leader of a snapshot, is the one of the shard, which is in `state`, and that no
/// stream is open. Returns the range of the split child that the member observes the parent for, if it does.
fn check_leader<F: Fs + 'static, R: ReplicationProvider + 'static>(
    state: &ShardState<F, R>,
    term: i64,
) -> Result<Option<&SplitRange>, ShardError> {
    let split = match &**state {
        ShardStateInner::Follower(follower) if follower.is_streaming() => {
            return Err(ShardError::StreamAlreadyOpen);
        }
        ShardStateInner::Follower(follower) => follower.split.as_ref(),
        _ => None,
    };
    // A member without a term takes any
    if state.term() != INVALID_TERM {
        check_term(term, state.term())?;
    }
    Ok(split)
}
