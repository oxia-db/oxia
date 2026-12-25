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

//! A shard between two leaders.

use buffa::EnumValue;
use oxia_async::Promise;
use oxia_db::INVALID_TERM;
use roble::Fs;

use super::follow::snapshot;
use super::replica::{Applying, Local, Replica, Stream};
use super::stopped::check_new_term;
use super::term::{FencedHead, Leadership, Role, ShardStatus, SplitRange, TermConfig};
use super::{Change, Follower, Leader, ShardRole, Stopped, Storage};
use crate::error::{ShardError, WalError};
use crate::rpc::rpc_provider::ReplicationRpc;
use crate::wal::ShardLog;

/// A shard in a term that has no leader yet, as far as this member knows: it takes no
/// entry, and tells the coordinator where its log ends. It still applies the entries that
/// it knows are committed.
pub(super) struct Fenced<F: Fs, R> {
    storage: Storage<F, R>,
    local: Replica,
    /// The highest commit offset that the member knows of, as [`Stopped`]'s.
    commit_offset: i64,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Fenced<F, R> {
    pub(super) fn new(stopped: Stopped<F, R>) -> Self {
        let Stopped {
            storage,
            commit_offset,
        } = stopped;
        let ctx = storage.env.ctx.child_token();
        let local = Local::new(ctx, Applying::new(storage.clone()));
        Fenced {
            storage,
            local: Replica::Local(local),
            commit_offset,
        }
    }

    /// Where the log ends, for the election, and what is known to be committed: the leader
    /// of the term doesn't truncate the shard below it.
    pub(super) async fn head(&self) -> Result<FencedHead, ShardError> {
        let env = &self.storage.env;
        let head_entry_id = self.storage.head().await?;
        let commit_offset = self.storage.watches.commit_offset();
        let commit_offset = commit_offset.max(self.commit_offset);
        tracing::info!(
            namespace = env.namespace,
            shard = env.shard,
            term = self.storage.term,
            head_term = head_entry_id.term,
            head_offset = head_entry_id.offset,
            commit_offset,
            "Shard successfully initialized in new term"
        );
        let features = self.storage.sm.features();
        Ok(FencedHead {
            head_entry_id,
            features_enabled: features.iter().map(EnumValue::from).collect(),
            commit_offset,
        })
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardRole<F, R> for Fenced<F, R> {
    fn role(&self) -> Role {
        Role::Fenced
    }

    fn storage(&self) -> &Storage<F, R> {
        &self.storage
    }

    async fn stop(self) -> Stopped<F, R> {
        self.local.close().await;
        Stopped {
            storage: self.storage,
            commit_offset: self.commit_offset,
        }
    }

    async fn status(&self) -> ShardStatus {
        self.storage.status(Role::Fenced)
    }

    async fn new_term(self, term: i64, config: Option<&TermConfig>) -> Change<F, R, FencedHead> {
        if let Err(error) = check_new_term(&self.storage, term, config) {
            return (Some(self.into()), Err(error));
        }
        self.stop().await.fence(term, config).await
    }

    async fn become_leader(
        self,
        leadership: &Leadership,
        cancelled: impl Future<Output = ()>,
    ) -> Change<F, R, ()> {
        if let Err(error) = self.storage.check_term(leadership.term) {
            return (Some(self.into()), Err(error));
        }
        let stopped = self.stop().await;
        match Leader::elect(stopped.storage.clone(), leadership, cancelled).await {
            Ok(leader) => (Some(leader.into()), Ok(())),
            Err(error) => (Some(Fenced::new(stopped).into()), Err(error)),
        }
    }

    async fn truncate(self, term: i64, head_offset: i64) -> Change<F, R, i64> {
        match truncate_log(&self.storage, term, head_offset).await {
            Ok(head_offset) => {
                let follower = Follower::new(self.stop().await, None);
                follower.join();
                (Some(follower.into()), Ok(head_offset))
            }
            Err(error) => (Some(self.into()), Err(error)),
        }
    }

    async fn replicate(
        self,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Change<F, R, Promise<Result<(), ShardError>>> {
        if term != INVALID_TERM
            && let Err(error) = self.storage.check_term(term)
        {
            return (Some(self.into()), Err(error));
        }
        let mut follower = Follower::new(self.stop().await, split);
        let ended = follower.follow(stream);
        (Some(follower.into()), Ok(ended))
    }

    async fn install_snapshot(
        self,
        _: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Change<F, R, ()> {
        snapshot::install(self, split, stream).await
    }
}

/// Drops the entries of the log of `storage` after `head_offset`, the last one that it has
/// in common with the leader of `term`. Returns the offset of the last one left.
///
/// # Errors
///
/// - [`ShardError::InvalidTerm`]: the term isn't the shard's.
/// - [`ShardError::TruncateBelowCommitOffset`]: that drops entries that the database
///   applied.
/// - [`ShardError::Unavailable`]: the log failed, or refused to drop an entry that a
///   majority committed.
pub(super) async fn truncate_log<F: Fs + 'static, R>(
    storage: &Storage<F, R>,
    term: i64,
    head_offset: i64,
) -> Result<i64, ShardError> {
    storage.check_term(term)?;
    let commit_offset = storage.watches.applied_offset();
    if head_offset < commit_offset {
        return Err(ShardError::TruncateBelowCommitOffset {
            offset: head_offset,
            commit_offset,
        });
    }
    let (env, log) = (&storage.env, &storage.log);
    if ShardLog::is_empty(log) {
        return Ok(log.last_offset());
    }
    let last_offset = log.last_offset();
    let truncated = log.truncate_after(head_offset).await;
    if let Err(WalError::Log(fanwal::Error::BelowCommit { commit })) = &truncated {
        tracing::error!(
            namespace = env.namespace,
            shard = env.shard,
            head_offset,
            commit,
            "Bug: the leader truncates entries that a quorum committed"
        );
    }
    truncated.map_err(|error| {
        ShardError::from(error).unavailable(format!(
            "failed to truncate wal. truncate-offset: {head_offset} - wal-last-offset: {last_offset}"
        ))
    })?;
    Ok(log.last_offset())
}
