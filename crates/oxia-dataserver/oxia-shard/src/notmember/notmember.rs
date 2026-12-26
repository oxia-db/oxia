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

use roble::Fs;

use crate::Role;
use crate::files::Files;
use crate::replica::Replica;
use crate::rpc::ReplicationRpc;
use crate::shard::ShardRole;

/// A shard that has no term yet: a leader called this member before the coordinator did,
/// or the member lost its files.
pub(crate) struct NotMember<F: Fs, R> {
    files: Files<F, R>,
}

impl<F: Fs, R> NotMember<F, R> {
    pub(crate) fn new(files: Files<F, R>) -> Self {
        files.replica.publish(Role::NotMember);
        NotMember { files }
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardRole<F, R> for NotMember<F, R> {
    fn replica(&self) -> &Replica<F, R> {
        &self.files.replica
    }

    async fn stop(self) -> Files<F, R> {
        self.files
    }
}
