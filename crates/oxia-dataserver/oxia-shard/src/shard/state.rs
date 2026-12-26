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

//! A shard, in whatever role it has.

use roble::Fs;

use super::ShardRole;
use crate::files::Files;
use crate::notmember::NotMember;
use crate::replica::Replica;
use crate::rpc::ReplicationRpc;

/// A shard whose files are open, in the role that it has in its term.
pub(crate) enum ShardState<F: Fs + 'static, R: ReplicationRpc + 'static> {
    /// It has no term yet.
    NotMember(NotMember<F, R>),
}

macro_rules! from_role {
    ($($role:ident),*) => {$(
        impl<F: Fs + 'static, R: ReplicationRpc + 'static> From<$role<F, R>> for ShardState<F, R> {
            fn from(role: $role<F, R>) -> Self {
                ShardState::$role(role)
            }
        }
    )*};
}

from_role!(NotMember);

/// The shard of `files`, which has no role: no member of its term, as it has none.
impl<F: Fs + 'static, R: ReplicationRpc + 'static> From<Files<F, R>> for ShardState<F, R> {
    fn from(files: Files<F, R>) -> Self {
        NotMember::new(files).into()
    }
}

macro_rules! in_role {
    ($state:expr, $role:ident => $call:expr) => {
        match $state {
            ShardState::NotMember($role) => $call,
        }
    };
}

/// Passes each call to the role.
impl<F: Fs + 'static, R: ReplicationRpc + 'static> ShardRole<F, R> for ShardState<F, R> {
    fn replica(&self) -> &Replica<F, R> {
        in_role!(self, role => role.replica())
    }

    async fn stop(self) -> Files<F, R> {
        in_role!(self, role => role.stop().await)
    }
}
