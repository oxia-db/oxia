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

//! A shard between two leaders, [`Fenced`]. A new term [fences](fence) it, whatever it did in the
//! one before, and it stays so until it leads the term, or follows its leader:
//!
//! - it takes no entry, and tells the coordinator where its log ends, its [`FencedHead`];
//! - it still applies the entries that it knows are committed;
//! - it [drops](truncate) those that the leader of the term doesn't have,
//!   when the leader asks.

use std::cell::Cell;
use std::rc::Rc;

use buffa::EnumValue;
use oxia_async::{CancellationToken, Promise};
use oxia_ds_db::{Database, DatabaseReader};
use oxia_proto::replication::{EntryId, Feature};
use oxia_stream::{Replies, Requests};
use roble::Fs;

use crate::error::ShardError;
use crate::log::Log;
use crate::shard::{ShardContext, Storage};
use crate::state::CommitOffset;
use crate::state::apply_worker::{Applier, ApplyWorker};
use crate::state::leader::become_leader;
use crate::state::{Changed, check_new_term, check_term, fence, follow, truncate};
use crate::transport::ReplicationProvider;
use crate::{
    Leadership, NewTermConfig, Role, ShardLifecycle, ShardReader, ShardRole, ShardSession,
    ShardStatus, ShardWriter, SplitRange,
};

/// Where the log of a shard ends once it is fenced in a new term, which the
/// coordinator elects the leader from.
#[derive(Clone, Debug, PartialEq)]
pub struct FencedHead {
    /// The term that the shard is fenced in.
    pub term: i64,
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
pub(crate) struct Fenced<F: Fs + 'static, R: ReplicationProvider + 'static> {
    shard: Rc<ShardContext<F, R>>,
    term: i64,
    log: Log,
    has_followed: bool,
    /// What applies the entries, and what is committed. None once it has closed.
    running: Cell<Option<(ApplyWorker<F>, CommitOffset)>>,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> Fenced<F, R> {
    /// The shard of `storage`, whose state has closed, or that just opened. It may have
    /// [followed](ShardLifecycle::followed) the leader of the term before.
    pub(crate) fn new(
        shard: &Rc<ShardContext<F, R>>,
        storage: Storage<F>,
        has_followed: bool,
    ) -> Self {
        let Storage { log, db, commit } = storage;
        let term = db.reader().term().number;
        let ctx = shard.ctx.child_token();
        let applier = Applier::new(shard, term, &log, commit.committed());
        let worker = ApplyWorker::new(ctx, applier, db);
        Fenced {
            shard: Rc::clone(shard),
            term,
            log,
            has_followed,
            running: Cell::new(Some((worker, commit))),
        }
    }
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardRole for Fenced<F, R> {
    fn role(&self) -> Role {
        Role::Fenced
    }
}

/// It refuses the clients, who go to the leader.
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardWriter for Fenced<F, R> {}
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardReader<F> for Fenced<F, R> {}
impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardSession for Fenced<F, R> {}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> ShardLifecycle<F, R> for Fenced<F, R> {
    fn term(&self) -> i64 {
        self.term
    }

    fn log(&self) -> Option<&Log> {
        Some(&self.log)
    }

    fn followed(&self) -> Option<i64> {
        self.has_followed.then_some(self.term)
    }

    async fn close(&self) -> Result<Storage<F>, ShardError> {
        let (worker, commit) = self.running.take().ok_or(ShardError::Closed)?;
        let db = worker.close().await?;
        let log = self.log.clone();
        Ok(Storage { log, db, commit })
    }

    async fn new_term(
        &self,
        term: Option<i64>,
        config: Option<NewTermConfig>,
    ) -> Result<Changed<F, R, FencedHead>, ShardError> {
        let term = check_new_term(&self.shard, self.term, term, config.as_ref())?;
        let storage = self.close().await?;
        Ok(fence(&self.shard, storage, term, config.as_ref(), self.followed()).await)
    }

    async fn become_leader(
        &self,
        ctx: &CancellationToken,
        leadership: Leadership,
    ) -> Result<Changed<F, R, ()>, ShardError> {
        check_term(leadership.term, self.term)?;
        let storage = self.close().await?;
        become_leader(ctx, &self.shard, storage, &leadership, self.followed()).await
    }

    async fn get_status(&self) -> Result<ShardStatus, ShardError> {
        Ok(ShardStatus::of_member(self.role(), self.term, &self.log))
    }

    /// It then follows the leader that asked.
    async fn truncate(
        &self,
        term: i64,
        head_offset: i64,
    ) -> Result<Changed<F, R, i64>, ShardError> {
        check_term(term, self.term)?;
        let storage = self.close().await?;
        Ok(truncate(&self.shard, storage, None, head_offset).await)
    }

    /// The first entry of the stream makes it a follower for the others.
    async fn append_entries(
        &self,
        term: i64,
        split: Option<SplitRange>,
        requests: Requests,
        replies: Replies,
    ) -> Result<Changed<F, R, Promise<Result<(), ShardError>>>, ShardError> {
        check_term(term, self.term)?;
        let storage = self.close().await?;
        Ok(follow(
            &self.shard,
            storage,
            split,
            false,
            (requests, replies),
        ))
    }
}
