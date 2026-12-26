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

use std::rc::Rc;

use buffa::EnumValue;
use oxia_async::Promise;
use oxia_db::{Database, INVALID_OFFSET, INVALID_TERM, feature};
use oxia_proto::replication::{EntryId, Feature};
use roble::Fs;

use crate::error::ShardError;
use crate::follower::{Follower, snapshot};
use crate::leader;
use crate::replica::{Applying, Replica, Storage};
use crate::rpc::{ReplicationRpc, Stream};
use crate::shard::{Changed, ShardRole, ShardState};
use crate::{Leadership, NewTermConfig, Role, ShardStatus, SplitRange};

/// Where the log of a shard ends once it is fenced in a new term, which the
/// coordinator elects the leader from.
#[derive(Clone, Debug, PartialEq)]
pub struct FencedHead {
    /// The last entry of the log, synced.
    pub head_entry_id: EntryId,
    /// The features that the database enabled.
    pub features_enabled: Vec<EnumValue<Feature>>,
    /// The offset up to which the entries are committed: those up to it, and
    /// up to the head, are. The leader doesn't truncate the shard below it.
    pub commit_offset: i64,
}

/// A shard in a term that has no leader yet, as far as this member knows: it takes no
/// entry, and tells the coordinator where its log ends. It still applies the entries that
/// it knows are committed.
pub(crate) struct Fenced<F: Fs, R> {
    replica: Replica<F, R>,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Fenced<F, R> {
    pub(crate) fn new(storage: Storage<F, R>) -> Self {
        let ctx = storage.env.ctx.child_token();
        Fenced {
            replica: Replica::new(ctx, Applying::new(storage)),
        }
    }

    /// Where the log ends, for the election, and what is known to be committed: the leader
    /// of the term doesn't truncate the shard below it.
    async fn head(&self) -> Result<FencedHead, ShardError> {
        let storage = self.replica.storage();
        let (env, offsets) = (&storage.env, &storage.offsets);
        let mut head_entry_id = storage.last_entry_id().await?;
        if head_entry_id.offset == INVALID_OFFSET {
            // A log without an entry, as after a snapshot, ends where the database does, at an
            // entry of no term
            head_entry_id.offset = offsets.applied_offset();
        }
        let commit_offset = offsets.commit_offset().max(offsets.heard_offset());
        tracing::info!(
            namespace = env.namespace,
            shard = env.shard,
            term = storage.term,
            head_term = head_entry_id.term,
            head_offset = head_entry_id.offset,
            commit_offset,
            "Shard successfully initialized in new term"
        );
        let features = storage.db.features();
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
        self.replica.storage()
    }

    async fn stop(self) -> Storage<F, R> {
        self.replica.close().await
    }

    async fn status(&self) -> ShardStatus {
        self.storage().status(Role::Fenced)
    }

    async fn new_term(
        self,
        term: i64,
        config: Option<&NewTermConfig>,
    ) -> Changed<F, R, FencedHead> {
        if let Err(error) = check_new_term(self.storage(), term, config) {
            return (Some(self.into()), Err(error));
        }
        fence(self.stop().await, term, config).await
    }

    async fn become_leader(
        self,
        leadership: &Leadership,
        cancelled: impl Future<Output = ()>,
    ) -> Changed<F, R, ()> {
        if let Err(error) = self.storage().check_term(leadership.term) {
            return (Some(self.into()), Err(error));
        }
        let storage = self.stop().await;
        match leader::become_leader(storage.clone(), leadership, cancelled).await {
            Ok(leader) => (Some(leader.into()), Ok(())),
            Err(error) => (Some(Fenced::new(storage).into()), Err(error)),
        }
    }

    async fn truncate(self, term: i64, head_offset: i64) -> Changed<F, R, i64> {
        match truncate_log(self.storage(), term, head_offset).await {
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
    ) -> Changed<F, R, Promise<Result<(), ShardError>>> {
        if term != INVALID_TERM
            && let Err(error) = self.storage().check_term(term)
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
    ) -> Changed<F, R, ()> {
        snapshot::install(self, split, stream).await
    }
}

/// Fences the shard of `storage`, whose role ended, in `term`, with `config`, once they are
/// [checked](check_new_term).
///
/// The database takes the key sorting of the term: one that a stream of the leader
/// opened, before the first term, sorts its keys hierarchically. If it can't, it stays
/// as it was, for the next new term to convert.
pub(crate) async fn fence<F: Fs + 'static, R: ReplicationRpc + 'static>(
    mut storage: Storage<F, R>,
    term: i64,
    config: Option<&NewTermConfig>,
) -> Changed<F, R, FencedHead> {
    let current = storage.db.key_sorting();
    let key_sorting = config.and_then(|config| config.key_sorting);
    if let Some(key_sorting) = key_sorting.filter(|wanted| *wanted != current) {
        // The files open again, and the member still knows what the leader told it
        let (env, heard) = (Rc::clone(&storage.env), storage.offsets.heard_offset());
        storage = match storage.convert(key_sorting).await {
            Ok(converted) => converted,
            Err(error) => {
                let error = error.unavailable("database conversion failed");
                let recovered = Storage::recover(env).await;
                let recovered = recovered.inspect(|storage| storage.offsets.hear(heard));
                return (recovered.map(ShardState::from), Err(error));
            }
        };
        storage.offsets.hear(heard);
    }
    if let Err(error) = storage.record_term(term, config).await {
        let error = error.unavailable("persistent term failed");
        return (Some(storage.into()), Err(error));
    }
    let fenced = Fenced::new(storage);
    let head = fenced.head().await;
    let head = head.map_err(|error| error.unavailable("get head entry failed"));
    (Some(fenced.into()), head)
}

/// Checks that the shard of `storage` can take `term`, with `config`, before anything of it
/// changes.
///
/// # Errors
///
/// - [`ShardError::InvalidTerm`]: the term is before the shard's.
/// - [`ShardError::UnsupportedFeatures`]: it pins features that this binary doesn't
///   support.
pub(crate) fn check_new_term<F: Fs, R>(
    storage: &Storage<F, R>,
    term: i64,
    config: Option<&NewTermConfig>,
) -> Result<(), ShardError> {
    let (env, current) = (&storage.env, storage.term);
    if term < current {
        tracing::warn!(
            namespace = env.namespace,
            shard = env.shard,
            current_term = current,
            new_term = term,
            "Failed to fence with invalid term"
        );
        return Err(ShardError::InvalidTerm { term, current });
    }
    let pinned = config.into_iter().flat_map(|config| &config.features);
    let features = feature::unsupported(pinned.copied());
    if features.is_empty() {
        return Ok(());
    }
    tracing::error!(
        namespace = env.namespace,
        shard = env.shard,
        new_term = term,
        unsupported = ?features,
        "Rejecting new term: it pins features not supported by this binary"
    );
    Err(ShardError::UnsupportedFeatures { term, features })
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
pub(crate) async fn truncate_log<F: Fs + 'static, R>(
    storage: &Storage<F, R>,
    term: i64,
    head_offset: i64,
) -> Result<i64, ShardError> {
    storage.check_term(term)?;
    let commit_offset = storage.offsets.applied_offset();
    if head_offset < commit_offset {
        return Err(ShardError::TruncateBelowCommitOffset {
            offset: head_offset,
            commit_offset,
        });
    }
    let last_offset = storage.last_offset();
    if last_offset == INVALID_OFFSET {
        return Ok(INVALID_OFFSET);
    }
    let next_offset = u64::try_from(head_offset + 1).unwrap_or(0);
    let truncated = storage.log.truncate(next_offset).await;
    if let Err(fanwal::Error::BelowCommit { commit }) = &truncated {
        tracing::error!(
            namespace = storage.env.namespace,
            shard = storage.env.shard,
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
    Ok(storage.last_offset())
}
