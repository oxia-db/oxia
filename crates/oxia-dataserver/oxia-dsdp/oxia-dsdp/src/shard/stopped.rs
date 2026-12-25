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

//! A shard between two roles.

use std::rc::Rc;

use oxia_db::INVALID_TERM;
use oxia_db::feature;
use oxia_key::compare::Encoder;
use roble::Fs;

use super::{Change, Fenced, NotMember, Shard, Storage};
use crate::controller::term::{FencedHead, TermConfig};
use crate::error::ShardError;
use crate::rpc::rpc_provider::ReplicationRpc;

/// What is left of a shard once the parts of its role ended: nothing reads or writes its
/// log and its database, until it takes another role.
pub(super) struct Stopped<F: Fs, R> {
    pub(super) storage: Storage<F, R>,
    /// The highest commit offset that the member knows of. It can be past what the member
    /// holds, unlike the one of its watches.
    pub(super) commit_offset: i64,
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Stopped<F, R> {
    /// A shard just opened, which no leader told anything.
    pub(super) fn opened(storage: Storage<F, R>) -> Self {
        Stopped {
            commit_offset: storage.watches.commit_offset(),
            storage,
        }
    }

    /// The shard, fenced in the term that its database recorded, or no member of it
    /// without one.
    pub(super) fn into_shard(self) -> Shard<F, R> {
        if self.storage.term == INVALID_TERM {
            NotMember::new(self.storage).into()
        } else {
            Fenced::new(self).into()
        }
    }

    /// Fences the shard in `term`, with the options of `config`, once they are
    /// [checked](check_new_term).
    ///
    /// The database takes the key sorting of the term: one that a stream of the leader
    /// opened, before the first term, sorts its keys hierarchically. If it can't, it stays
    /// as it was, for the next new term to convert.
    pub(super) async fn fence(
        mut self,
        term: i64,
        config: Option<&TermConfig>,
    ) -> Change<F, R, FencedHead> {
        let encoder = self.storage.sm.encoder();
        let key_sorting = config.and_then(|config| config.key_sorting);
        if let Some(key_sorting) = key_sorting.filter(|wanted| *wanted != encoder) {
            self = match self.convert(key_sorting).await {
                Ok(converted) => converted,
                Err((left, error)) => {
                    let error = error.unavailable("database conversion failed");
                    return (left.map(Stopped::into_shard), Err(error));
                }
            };
        }
        if let Err(error) = self.storage.record_term(term, config).await {
            let error = error.unavailable("persistent term failed");
            return (Some(self.into_shard()), Err(error));
        }
        let fenced = Fenced::new(self);
        let head = fenced.head().await;
        let head = head.map_err(|error| error.unavailable("get head entry failed"));
        (Some(fenced.into()), head)
    }

    /// Closes the log and the database, and opens them again with `key_sorting`, which
    /// converts the database.
    ///
    /// # Errors
    ///
    /// Why it couldn't, with the shard as it was, or without it if its files don't open
    /// any more.
    async fn convert(self, key_sorting: Encoder) -> Result<Self, (Option<Self>, ShardError)> {
        let env = Rc::clone(&self.storage.env);
        let commit_offset = self.commit_offset;
        let stopped = |storage| Stopped {
            storage,
            commit_offset,
        };
        let converted = async {
            self.storage.close().await?;
            Storage::open(Rc::clone(&env), Some(key_sorting)).await
        };
        match converted.await {
            Ok(storage) => Ok(stopped(storage)),
            Err(error) => {
                let (storage, error) = Storage::recover(env, error).await;
                Err((storage.map(stopped), error))
            }
        }
    }
}

/// Checks that the shard of `storage` can take `term`, with the options of `config`,
/// before anything of it changes.
///
/// # Errors
///
/// - [`ShardError::InvalidTerm`]: the term is before the shard's.
/// - [`ShardError::UnsupportedFeatures`]: it pins features that this binary doesn't
///   support.
pub(super) fn check_new_term<F: Fs, R>(
    storage: &Storage<F, R>,
    term: i64,
    config: Option<&TermConfig>,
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
