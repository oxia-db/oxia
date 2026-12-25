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

//! A shard without a term.

use oxia_async::Promise;
use roble::Fs;

use super::follow::snapshot;
use super::replica::Stream;
use super::stopped::check_new_term;
use super::term::{FencedHead, Leadership, Role, ShardStatus, SplitRange, TermConfig};
use super::{Change, ShardRole, Stopped, Storage};
use crate::error::ShardError;
use crate::rpc::rpc_provider::ReplicationRpc;

/// A shard that has no term yet: a leader called this member before the coordinator did,
/// or the member lost its files. It takes a new term, or the snapshot of a leader.
pub(super) struct NotMember<F: Fs, R> {
    storage: Storage<F, R>,
}

impl<F: Fs, R> NotMember<F, R> {
    pub(super) fn new(storage: Storage<F, R>) -> Self {
        NotMember { storage }
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardRole<F, R> for NotMember<F, R> {
    fn role(&self) -> Role {
        Role::NotMember
    }

    fn storage(&self) -> &Storage<F, R> {
        &self.storage
    }

    async fn stop(self) -> Stopped<F, R> {
        Stopped::opened(self.storage)
    }

    async fn status(&self) -> ShardStatus {
        self.storage.status(Role::NotMember)
    }

    async fn new_term(self, term: i64, config: Option<&TermConfig>) -> Change<F, R, FencedHead> {
        if let Err(error) = check_new_term(&self.storage, term, config) {
            return (Some(self.into()), Err(error));
        }
        self.stop().await.fence(term, config).await
    }

    async fn become_leader(self, _: &Leadership, _: impl Future<Output = ()>) -> Change<F, R, ()> {
        let role = Role::NotMember;
        (Some(self.into()), Err(ShardError::InvalidStatus { role }))
    }

    async fn truncate(self, _: i64, _: i64) -> Change<F, R, i64> {
        let role = Role::NotMember;
        (Some(self.into()), Err(ShardError::InvalidStatus { role }))
    }

    // The leader then sends it a snapshot
    async fn replicate(
        self,
        _: i64,
        _: Option<SplitRange>,
        _: Stream,
    ) -> Change<F, R, Promise<Result<(), ShardError>>> {
        (Some(self.into()), Err(ShardError::NotMember))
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
