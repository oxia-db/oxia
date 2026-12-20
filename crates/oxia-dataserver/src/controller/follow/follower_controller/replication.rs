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

use oxia_common::rpc::grpc::{Code, Status};
use oxia_proto::replication::ServingStatus;
use roble::Fs;

use super::error::FollowerError;
use super::follower_controller::FollowerController;
use crate::controller::follow::log_synchronizer::{LogSynchronizer, LogSynchronizerParams};
use crate::db::INVALID_TERM;
use crate::router::stream::ShardEnd;

impl<F: Fs + 'static> FollowerController<F> {
    /// Serves the replication stream `stream` of the leader of `term`, or of a
    /// leader that doesn't send its term when it is -1, as Go's
    /// `AppendEntries`: it appends the entries that the leader sends, and acks
    /// them once synced, until the stream ends, and ends it with its status.
    /// A stream of the leader of the term replaces the one it opened before.
    ///
    /// # Errors
    ///
    /// - [`FollowerError::Closed`]: the follower is closed.
    /// - [`FollowerError::NotMember`]: the follower has no term yet.
    /// - [`FollowerError::InvalidTerm`]: the term isn't the follower's, or an
    ///   entry's is not.
    /// - [`FollowerError::Replicating`]: a leader without a term opens a
    ///   stream while another is open.
    /// - [`FollowerError::InvalidNextOffset`]: an entry doesn't follow the
    ///   last one.
    /// - [`FollowerError::Canceled`]: the stream was replaced, or the follower
    ///   fenced or closed, or the leader is gone.
    /// - Those of the log.
    pub async fn append_entries(&self, stream: ShardEnd, term: i64) -> Result<(), FollowerError> {
        let synchronizer = match self.new_log_synchronizer(stream, term).await {
            Ok(synchronizer) => synchronizer,
            Err(rejected) => {
                let (error, stream) = *rejected;
                stream.close(error.status());
                return Err(error);
            }
        };
        let (result, stream) = synchronizer.sync_and_close().await;
        stream.close(match &result {
            Ok(()) => Status::new(Code::Ok, ""),
            Err(error) => error.status(),
        });
        result
    }

    async fn new_log_synchronizer(
        &self,
        stream: ShardEnd,
        term: i64,
    ) -> Result<Rc<LogSynchronizer<F>>, Box<(FollowerError, ShardEnd)>> {
        if self.closed.get() {
            return Err(Box::new((FollowerError::Closed, stream)));
        }
        let _lock = self.rw_mutex.write().await;
        if self.closed.get() {
            return Err(Box::new((FollowerError::Closed, stream)));
        }
        if self.status.get() == ServingStatus::NOT_MEMBER {
            return Err(Box::new((FollowerError::NotMember, stream)));
        }
        if term != INVALID_TERM && term != self.term.get() {
            let current = self.term.get();
            return Err(Box::new((
                FollowerError::InvalidTerm { term, current },
                stream,
            )));
        }
        let old = self.log_synchronizer.borrow().clone();
        if let Some(old) = old.filter(|old| old.is_valid()) {
            if term == INVALID_TERM {
                return Err(Box::new((FollowerError::Replicating, stream)));
            }
            tracing::warn!(
                namespace = self.namespace,
                shard = self.shard,
                term,
                "Replacing the replication stream of the leader"
            );
            old.close().await;
        }
        let status = Rc::clone(&self.status);
        let synchronizer = LogSynchronizer::new(LogSynchronizerParams {
            namespace: self.namespace.clone(),
            shard: self.shard,
            term: self.term.get(),
            runtime: self.runtime.clone(),
            wal: Rc::clone(&self.wal),
            advertised_commit_offset: Rc::clone(&self.advertised_commit_offset),
            last_appended_offset: Rc::clone(&self.last_appended_offset),
            state_applier_cond: Rc::clone(&self.state_applier_cond),
            stream,
            on_append: Box::new(move || status.set(ServingStatus::FOLLOWER)),
            write_latency: Rc::clone(&self.metrics.write_latency),
        });
        *self.log_synchronizer.borrow_mut() = Some(Rc::clone(&synchronizer));
        Ok(synchronizer)
    }
}
