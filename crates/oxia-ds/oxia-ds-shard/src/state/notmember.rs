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
//! A shard without a term, [`NotMember`].

use std::cell::Cell;
use std::rc::Rc;

use oxia_async::Promise;
use oxia_ds_db::INVALID_TERM;
use oxia_proto::replication::EntryId;
use oxia_stream::{Replies, Requests};
use roble::Fs;

use crate::error::ShardError;
use crate::log::Log;
use crate::shard::{ShardContext, Storage};
use crate::state::{Changed, check_new_term, fence};
use crate::transport::ReplicationProvider;
use crate::{
    FencedHead, NewTermConfig, Role, ShardLifecycle, ShardReader, ShardRole, ShardSession,
    ShardStatus, ShardWriter, SplitRange,
};

/// A shard that has no term, as far as anyone knows: nobody has opened its files yet, or they closed, or they have
/// none. That is so if a leader called this member before the coordinator did, or if the member lost its files.
/// Nothing works on them, and only a new term, a snapshot or its deletion changes it.
pub(crate) struct NotMember<F: Fs + 'static, R: ReplicationProvider + 'static> {
    shard: Rc<ShardContext<F, R>>,
    /// The log, if a change opened the files: the next change opens them otherwise.
    log: Option<Log>,
    /// None without files, and once it has closed.
    storage: Cell<Option<Storage<F>>>,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> NotMember<F, R> {
    /// The one of a shard whose files are open, with its storage, or are not.
    pub(crate) fn new(shard: &Rc<ShardContext<F, R>>, storage: Option<Storage<F>>) -> Self {
        NotMember {
            shard: Rc::clone(shard),
            log: storage.as_ref().map(|storage| storage.log.clone()),
            storage: Cell::new(storage),
        }
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardRole for NotMember<F, R> {
    fn role(&self) -> Role {
        Role::NotMember
    }
}

/// It refuses the clients, who go to the leader.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardWriter for NotMember<F, R> {}
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardReader<F> for NotMember<F, R> {}
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardSession for NotMember<F, R> {}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardLifecycle<F, R> for NotMember<F, R> {
    fn term(&self) -> i64 {
        INVALID_TERM
    }

    fn log(&self) -> Option<&Log> {
        self.log.as_ref()
    }

    async fn close(&self) -> Result<Storage<F>, ShardError> {
        self.storage.take().ok_or(ShardError::Closed)
    }

    async fn new_term(
        &self,
        term: Option<i64>,
        config: Option<NewTermConfig>,
    ) -> Result<Changed<F, R, FencedHead>, ShardError> {
        let term = check_new_term(&self.shard, INVALID_TERM, term, config.as_ref())?;
        let storage = self.close().await?;
        Ok(fence(&self.shard, storage, term, config.as_ref(), None).await)
    }

    async fn get_status(&self) -> Result<ShardStatus, ShardError> {
        let log = self.log.as_ref().ok_or(ShardError::NotMember)?;
        Ok(ShardStatus::of_member(self.role(), INVALID_TERM, log))
    }

    async fn truncate(&self, _: i64, _: EntryId) -> Result<Changed<F, R, EntryId>, ShardError> {
        let role = Role::NotMember;
        Err(ShardError::RoleInvalid { role })
    }

    /// Its leader then sends it a snapshot.
    async fn append_entries(
        &self,
        _: i64,
        _: Option<SplitRange>,
        _: Requests,
        _: Replies,
    ) -> Result<Changed<F, R, Promise<Result<(), ShardError>>>, ShardError> {
        Err(ShardError::NotMember)
    }
}
