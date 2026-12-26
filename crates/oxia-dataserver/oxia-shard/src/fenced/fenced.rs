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
use oxia_async::{CancellationToken, Promise};
use oxia_db::{Database, INVALID_OFFSET, INVALID_TERM, feature};
use oxia_proto::replication::{EntryId, Feature};
use roble::Fs;

use crate::error::ShardError;
use crate::follower::{Follower, snapshot};
use crate::leader;
use crate::replica::{Applying, Replica};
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
    /// The shard of `replica`, whose role ended, or that just opened.
    pub(crate) fn new(mut replica: Replica<F, R>) -> Self {
        let ctx = replica.env().ctx.child_token();
        replica.start(ctx, Applying::new(&replica));
        Fenced { replica }
    }

    /// Where the log ends, for the election, and what is known to be committed: the leader
    /// of the term doesn't truncate the shard below it.
    async fn head(&self) -> Result<FencedHead, ShardError> {
        let (env, log) = (self.replica.env(), self.replica.log());
        let offsets = log.offsets();
        let mut head_entry_id = log.last_entry_id().await?;
        if head_entry_id.offset == INVALID_OFFSET {
            // A log without an entry, as after a snapshot, ends where the database does, at an
            // entry of no term
            head_entry_id.offset = offsets.applied_offset();
        }
        let commit_offset = offsets.commit_offset().max(offsets.heard_offset());
        tracing::info!(
            namespace = env.namespace,
            shard = env.shard,
            term = self.replica.term().number,
            head_term = head_entry_id.term,
            head_offset = head_entry_id.offset,
            commit_offset,
            "Shard successfully initialized in new term"
        );
        let features = self.replica.db().features();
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

    fn replica(&self) -> &Replica<F, R> {
        &self.replica
    }

    async fn stop(mut self) -> Replica<F, R> {
        self.replica.stop().await;
        self.replica
    }

    async fn status(&self) -> ShardStatus {
        self.replica.status(Role::Fenced)
    }

    async fn new_term(
        self,
        term: i64,
        config: Option<&NewTermConfig>,
    ) -> Changed<F, R, FencedHead> {
        if let Err(error) = check_new_term(&self.replica, term, config) {
            return (Some(self.into()), Err(error));
        }
        fence(self.stop().await, term, config).await
    }

    async fn become_leader(
        self,
        leadership: &Leadership,
        ctx: &CancellationToken,
    ) -> Changed<F, R, ()> {
        if let Err(error) = self.replica.check_term(leadership.term) {
            return (Some(self.into()), Err(error));
        }
        leader::become_leader(self.stop().await, leadership, ctx).await
    }

    async fn truncate(self, term: i64, head_offset: i64) -> Changed<F, R, i64> {
        match self.replica.truncate(term, head_offset).await {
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
            && let Err(error) = self.replica.check_term(term)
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
        ctx: &CancellationToken,
    ) -> Changed<F, R, ()> {
        snapshot::install(self, split, stream, ctx).await
    }
}

/// Fences the shard of `replica`, whose role ended, in `term`, with `config`, once they are
/// [checked](check_new_term).
///
/// The database takes the key sorting of the term: one that a stream of the leader
/// opened, before the first term, sorts its keys hierarchically. If it can't, it stays
/// as it was, for the next new term to convert.
pub(crate) async fn fence<F: Fs + 'static, R: ReplicationRpc + 'static>(
    mut replica: Replica<F, R>,
    term: i64,
    config: Option<&NewTermConfig>,
) -> Changed<F, R, FencedHead> {
    let current = replica.db().key_sorting();
    let key_sorting = config.and_then(|config| config.key_sorting);
    if let Some(key_sorting) = key_sorting.filter(|wanted| *wanted != current) {
        // The files open again, and the member still knows what the leader told it
        let env = Rc::clone(replica.env());
        let heard = replica.log().offsets().heard_offset();
        replica = match replica.convert(key_sorting).await {
            Ok(converted) => converted,
            Err(error) => {
                let error = error.unavailable("database conversion failed");
                let recovered = Replica::recover(env).await;
                let recovered = recovered.inspect(|replica| replica.log().offsets().hear(heard));
                return (recovered.map(ShardState::from), Err(error));
            }
        };
        replica.log().offsets().hear(heard);
    }
    if let Err(error) = replica.record_term(term, config).await {
        let error = error.unavailable("persistent term failed");
        return (Some(replica.into()), Err(error));
    }
    let fenced = Fenced::new(replica);
    let head = fenced.head().await;
    let head = head.map_err(|error| error.unavailable("get head entry failed"));
    (Some(fenced.into()), head)
}

/// Checks that the shard of `replica` can take `term`, with `config`, before anything of it
/// changes.
///
/// # Errors
///
/// - [`ShardError::InvalidTerm`]: the term is before the shard's.
/// - [`ShardError::UnsupportedFeatures`]: it pins features that this binary doesn't
///   support.
pub(crate) fn check_new_term<F: Fs, R>(
    replica: &Replica<F, R>,
    term: i64,
    config: Option<&NewTermConfig>,
) -> Result<(), ShardError> {
    let (env, current) = (replica.env(), replica.term().number);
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
