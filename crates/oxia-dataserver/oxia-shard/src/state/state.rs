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

//! The state of a shard, and what each change does to it.
//!
//! | Call of term `t` | `NotMember` | `Fenced` | `Follower` | `Leader` |
//! |---|---|---|---|---|
//! | `new_term` | `Fenced` | `Fenced` | `Fenced` | `Fenced`, not for its own term |
//! | `become_leader` | refused | `Leader` | `Leader` | refused |
//! | `truncate` | refused | `Follower` | `Follower`, but not once it has something of its leader | `Follower` |
//! | `replicate` | refused: a snapshot first | `Follower` | the next stream | `Follower` |
//! | `install_snapshot` | `Follower` | `Follower` | `Follower`, but not while a stream is open | refused once it is whole |
//! | `add_follower`, `remove_observer`, `freeze` | refused | refused | refused | the same `Leader` |
//! | `delete` | gone | gone | gone | gone |
//!
//! Each needs `t` to be the term of the shard, but for `new_term`, which takes a later one too, and for
//! `delete`, which takes any that isn't earlier. A stream or a snapshot may say none. Where there is
//! more than one reason to refuse a change, the order is Go's, as each function below has it. A change
//! that fails leaves the shard fenced, or without its files, for the next one to open.
//!
//! A state changes the shard itself: it closes, which gives it the [`Storage`](crate::state::Storage), and whoever
//! has that has the shard [become](crate::Shard::become_fenced) the next state, also if the change fails. Until
//! then the others still see the one that has closed, which tells its term and how far its log is.

use enum_dispatch::enum_dispatch;
use roble::Fs;

use crate::replication::ReplicationProvider;
use crate::state::fenced::Fenced;
use crate::state::follower::Follower;
use crate::state::leader::Leader;
use crate::state::notmember::NotMember;

/// A shard whose files are open, in the role that it has in its term. Each state takes the calls that change
/// the shard: those that it doesn't take, it refuses, and stays as it is.
#[enum_dispatch(ShardControl, ShardReplication, ShardLifecycle<F>)]
pub(crate) enum ShardState<F: Fs + 'static, R: ReplicationProvider + 'static> {
    NotMember(NotMember<F, R>),
    /// Its term has no leader yet, as far as this member knows.
    Fenced(Fenced<F, R>),
    /// It takes the entries of the leader of its term.
    Follower(Follower<F, R>),
    /// It leads its term. The calls of the clients have it too, and go on with it while the shard changes.
    Leader(Leader<F, R>),
}
