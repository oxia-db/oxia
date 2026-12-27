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

//! A shard without a term, [`NotMember`]: a leader called this member before the coordinator did, or
//! the member lost its files. It takes a new term, which fences it, or the snapshot of a leader,
//! which it then follows, and refuses the other calls.

use std::rc::Rc;

use oxia_async::{CancellationToken, Promise};
use oxia_db::{Database, DbReader};
use roble::Fs;

use crate::change::Stream;
use crate::context::ShardContext;
use crate::error::ShardError;
use crate::replication::ReplicationProvider;
use crate::state::fenced::{check_new_term, fence};
use crate::state::follower::snapshot;
use crate::state::{Outcome, ShardRole};
use crate::storage::OpenFiles;
use crate::{FencedHead, Leadership, NewTermConfig, Role, SplitRange};

/// A shard that has no term yet: a leader called this member before the coordinator did,
/// or the member lost its files. It takes a new term, or the snapshot of a leader.
pub(crate) struct NotMember<F: Fs, R> {
    shard_ctx: Rc<ShardContext<F, R>>,
    files: OpenFiles<F>,
}

impl<F: Fs, R> NotMember<F, R> {
    pub(crate) fn new(shard_ctx: Rc<ShardContext<F, R>>, files: OpenFiles<F>) -> Self {
        let (log, ..) = &files;
        shard_ctx.become_not_member(log.reader().clone());
        NotMember { shard_ctx, files }
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardRole<F, R> for NotMember<F, R> {
    fn shard_ctx(&self) -> &Rc<ShardContext<F, R>> {
        &self.shard_ctx
    }

    fn reader(&self) -> &DbReader<F> {
        self.files.1.reader()
    }

    async fn stop(self) -> OpenFiles<F> {
        self.files
    }

    async fn new_term(
        self,
        term: i64,
        config: Option<&NewTermConfig>,
    ) -> Outcome<F, R, FencedHead> {
        if let Err(error) = check_new_term(&self, term, config) {
            return (Some(self.into()), Err(error));
        }
        fence(self.shard_ctx, self.files, term, config).await
    }

    async fn become_leader(self, _: &CancellationToken, _: &Leadership) -> Outcome<F, R, ()> {
        let role = Role::NotMember;
        (Some(self.into()), Err(ShardError::RoleInvalid { role }))
    }

    async fn truncate(self, _: i64, _: i64) -> Outcome<F, R, i64> {
        let role = Role::NotMember;
        (Some(self.into()), Err(ShardError::RoleInvalid { role }))
    }

    // The leader then sends it a snapshot
    async fn replicate(
        self,
        _: i64,
        _: Option<SplitRange>,
        _: Stream,
    ) -> Outcome<F, R, Promise<Result<(), ShardError>>> {
        (Some(self.into()), Err(ShardError::NotMember))
    }

    async fn install_snapshot(
        self,
        ctx: &CancellationToken,
        term: i64,
        split: Option<SplitRange>,
        stream: Stream,
    ) -> Outcome<F, R, ()> {
        snapshot::install(ctx, self, term, split, stream).await
    }
}
