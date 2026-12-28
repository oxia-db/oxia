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

use oxia_async::Promise;
use oxia_db::{Database, DbReader};
use roble::Fs;

use crate::error::ShardError;
use crate::log::LogReader;
use crate::replication::ReplicationProvider;
use crate::state::{OpenFiles, Outcome, State, Stream};
use crate::{Role, Shard, SplitRange};

/// A shard that has no term yet: a leader called this member before the coordinator did, or the member lost
/// its files. Nothing works on them, and only a new term, a snapshot or its deletion changes it.
pub(crate) struct NotMember<F: Fs> {
    pub(super) files: OpenFiles<F>,
}

impl<F: Fs + 'static, R: ReplicationProvider + 'static> State<F, R> for NotMember<F> {
    fn role(&self) -> Role {
        Role::NotMember
    }

    fn reader(&self) -> &DbReader<F> {
        let (_, db, _) = &self.files;
        db.reader()
    }

    fn log(&self) -> &LogReader {
        let (log, _, _) = &self.files;
        log.reader()
    }

    async fn stop(self) -> OpenFiles<F> {
        self.files
    }

    /// Its leader then sends it a snapshot.
    async fn replicate(
        self,
        _: &Shard<F, R>,
        _: i64,
        _: Option<SplitRange>,
        _: Stream,
    ) -> Outcome<F, R, Promise<Result<(), ShardError>>> {
        self.refuse(ShardError::NotMember)
    }
}
