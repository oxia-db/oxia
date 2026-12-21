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

use std::rc::Rc;
use std::time::Duration;

use buffa::{Message, MessageView};
use bytes::Bytes;
use compio_sim_buggify::buggify;
use oxia_error::{Code, Status};
use oxia_proto::io::oxia::proto::v1::HashRange;
use oxia_proto::replication::{Feature, ServingStatus, SnapshotChunkView, SnapshotResponse};
use roble::Fs;

use super::database::{close_db, init_database};
use super::error::{FollowerError, unavailable};
use super::follower_controller::{FollowerController, HOLD_SNAPSHOT_RESPONSE};
use crate::router::stream::{ShardEnd, ToShard};
use oxia_db::{
    Db, DbError, DeferredSplitFilter, INVALID_TERM, SplitFilter, filter_db_for_split, kvstore,
};
use oxia_wal::INVALID_OFFSET;

impl<F: Fs + 'static> FollowerController<F> {
    /// Installs the snapshot that a leader sends on `stream`, as Go's
    /// `InstallSnapshot`: it replaces the log and the database, answers the
    /// commit offset of the snapshot, and makes the node a follower. The
    /// stream ends with its status.
    ///
    /// The log is cleared at the first chunk, and the database replaced once
    /// the last one is on disk. If the install fails, the follower goes on with
    /// the database that is on disk: its own until then, whole, which Go's has
    /// removed.
    ///
    /// # Errors
    ///
    /// - [`FollowerError::Closed`]: the follower is closed.
    /// - [`FollowerError::Replicating`]: a replication stream is open.
    /// - [`FollowerError::InvalidTerm`]: the snapshot's term isn't the
    ///   follower's.
    /// - [`FollowerError::Unavailable`]: the stream, the log, the database, or
    ///   the snapshot's files failed.
    pub async fn install_snapshot(&self, stream: ShardEnd) -> Result<(), FollowerError> {
        let result = self.install_snapshot0(&stream).await;
        stream.close(match &result {
            Ok(()) => Status::new(Code::Ok, ""),
            Err(error) => error.status(),
        });
        if let Err(error) = &result {
            tracing::error!(
                namespace = self.namespace,
                shard = self.shard,
                %error,
                "Follower controller installed snapshot with error"
            );
        }
        result
    }

    async fn install_snapshot0(&self, stream: &ShardEnd) -> Result<(), FollowerError> {
        if self.closed.get() {
            return Err(FollowerError::Closed);
        }
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            term = self.term.get(),
            "Installing snapshot..."
        );
        let _lock = self.rw_mutex.write().await;
        if self.closed.get() {
            return Err(FollowerError::Closed);
        }
        if self.log_synchronizer_is_valid() {
            return Err(FollowerError::Replicating);
        }

        stream.grant(1);
        let term = self.term.get();
        let Some(first_chunk) = next_chunk(stream, "failed to read first snapshot chunk").await?
        else {
            return Ok(());
        };
        let first = decode_chunk(&first_chunk)?;
        if term != INVALID_TERM && first.term != INVALID_TERM && term != first.term {
            return Err(FollowerError::InvalidTerm {
                term: first.term,
                current: term,
            });
        }

        self.snapshot_generation
            .set(self.snapshot_generation.get() + 1);
        self.wal
            .clear()
            .await
            .map_err(|e| unavailable("failed to clear WAL", e))?;
        self.last_appended_offset.set(INVALID_OFFSET);
        self.commit_offset.set(INVALID_OFFSET);
        self.advertised_commit_offset.set(INVALID_OFFSET);

        let result = self.replace_database(stream, &first).await;
        if result.is_err() && self.db.borrow().is_none() {
            self.recover_database().await;
        }
        result
    }

    async fn replace_database(
        &self,
        stream: &ShardEnd,
        first: &SnapshotChunkView<'_>,
    ) -> Result<(), FollowerError> {
        let old_db = self.db.borrow_mut().take();
        close_db(old_db)
            .await
            .map_err(|e| unavailable("failed to close Database", e))?;
        let mut loader = self
            .kv_factory
            .new_snapshot_loader(&self.namespace, self.shard)
            .await
            .map_err(|e| unavailable("failed to create snapshot loader", e))?;
        let loaded = self.load_snapshot_chunks(&mut loader, first, stream).await;
        let total_size = match loaded {
            Ok(total_size) => total_size,
            Err(error) => {
                let _ = loader.close().await;
                return Err(error);
            }
        };
        if let Err(error) = loader.complete().await {
            let _ = loader.close().await;
            return Err(unavailable("failed to complete snapshot", error));
        }
        let _ = loader.close().await;

        let (raw_term, raw_commit_offset, db) =
            init_database(&self.kv_factory, &self.namespace, self.shard, None)
                .await
                .map_err(|e| unavailable("failed to initialize database", e))?;
        *self.db.borrow_mut() = Some(Rc::new(db));
        self.term.set(raw_term);
        self.commit_offset.set(raw_commit_offset);
        self.last_appended_offset.set(raw_commit_offset);
        self.advertised_commit_offset.set(raw_commit_offset);

        let split_hash_range = self.split_hash_range.borrow().clone();
        if let Some(hash_range) = split_hash_range {
            let db = self.db()?;
            let parent_hash_range = self.split_parent_hash_range.borrow().clone();
            filter_split_snapshot(
                &db,
                &hash_range,
                parent_hash_range.as_ref(),
                self.now_millis(),
            )
            .await
            .map_err(|e| unavailable("failed to filter snapshot for split", e))?;
        }

        if buggify!(name = HOLD_SNAPSHOT_RESPONSE, p = 0.0) {
            let hold = compio_sim_buggify::value::<Duration>(HOLD_SNAPSHOT_RESPONSE);
            self.runtime.sleep(hold.unwrap_or_default()).await;
        }
        let response = SnapshotResponse {
            ack_offset: raw_commit_offset,
            ..SnapshotResponse::default()
        };
        stream
            .send(Bytes::from(response.encode_to_vec()))
            .await
            .map_err(|_| {
                unavailable("failed to send snapshot response", FollowerError::Canceled)
            })?;
        self.status.set(ServingStatus::FOLLOWER);
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            term = raw_term,
            snapshot_size = total_size,
            commit_offset = raw_commit_offset,
            "Successfully installed snapshot"
        );
        Ok(())
    }

    async fn recover_database(&self) {
        tracing::warn!(
            namespace = self.namespace,
            shard = self.shard,
            "Recovering database after failed snapshot install"
        );
        match init_database(&self.kv_factory, &self.namespace, self.shard, None).await {
            Ok((_, commit_offset, db)) => {
                *self.db.borrow_mut() = Some(Rc::new(db));
                self.last_appended_offset.set(commit_offset);
                self.commit_offset.set(commit_offset);
                self.advertised_commit_offset.set(commit_offset);
            }
            Err(error) => tracing::error!(
                namespace = self.namespace,
                shard = self.shard,
                %error,
                "Failed to recover database, follower is in a broken state"
            ),
        }
    }

    async fn load_snapshot_chunks(
        &self,
        loader: &mut kvstore::SnapshotLoader<F>,
        first: &SnapshotChunkView<'_>,
        stream: &ShardEnd,
    ) -> Result<i64, FollowerError> {
        self.add_chunk(loader, first).await?;
        let mut total_size = first.content.len() as i64;
        while let Some(chunk) = next_chunk(stream, "failed to read snapshot chunk").await? {
            let chunk = decode_chunk(&chunk)?;
            self.add_chunk(loader, &chunk).await?;
            total_size += chunk.content.len() as i64;
        }
        Ok(total_size)
    }

    async fn add_chunk(
        &self,
        loader: &mut kvstore::SnapshotLoader<F>,
        chunk: &SnapshotChunkView<'_>,
    ) -> Result<(), FollowerError> {
        let name = String::from_utf8_lossy(chunk.name);
        tracing::info!(
            namespace = self.namespace,
            shard = self.shard,
            chunk_name = %name,
            chunk_size = chunk.content.len(),
            chunk_progress = format!("{}/{}", chunk.chunk_index, chunk.chunk_count),
            "Applying snapshot chunk"
        );
        loader
            .add_chunk(&name, chunk.chunk_index, chunk.chunk_count, chunk.content)
            .await
            .map_err(|e| unavailable("failed to add snapshot chunk", e))
    }
}

async fn filter_split_snapshot<F: Fs>(
    db: &Db<F>,
    hash_range: &HashRange,
    parent_hash_range: Option<&HashRange>,
    timestamp: u64,
) -> Result<(), DbError> {
    let (parent_term, term_options) = db.read_term().await?;
    let deferred = term_options
        .features
        .iter()
        .any(|f| f.as_known() == Some(Feature::FEATURE_SPLIT_DEFERRED_FILTER));
    if deferred {
        let filter = DeferredSplitFilter {
            min_hash: hash_range.min,
            max_hash: hash_range.max,
            parent_term,
            cursor: Vec::new(),
        };
        return db
            .set_deferred_split_filter(filter, parent_hash_range, timestamp)
            .await;
    }
    filter_db_for_split(db.raw_kv(), hash_range).await?;
    db.reset_checksum();
    let filter = SplitFilter {
        min_hash: hash_range.min,
        max_hash: hash_range.max,
        parent_term,
    };
    db.set_split_filter(filter, timestamp).await
}

async fn next_chunk(
    stream: &ShardEnd,
    context: &'static str,
) -> Result<Option<Bytes>, FollowerError> {
    match stream.next().await {
        ToShard::Message(chunk) => {
            stream.grant(1);
            Ok(Some(chunk))
        }
        ToShard::HalfClose => Ok(None),
        ToShard::Cancel => Err(unavailable(context, FollowerError::Canceled)),
    }
}

fn decode_chunk(chunk: &Bytes) -> Result<SnapshotChunkView<'_>, FollowerError> {
    SnapshotChunkView::decode_view(chunk).map_err(FollowerError::InvalidMessage)
}
