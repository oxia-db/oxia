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

//! The tests of a shard that leads, through its calls, one file per behavior, with
//! their shared fixtures.

mod apply;
mod close;
mod fixtures;
mod followers;
mod metrics;
mod notifications;
mod observers;
mod read;
mod recovery;
mod requests;
mod secondary_index_get;
mod secondary_index_scan;
mod status;
mod term;
mod write;

pub(super) use self::fixtures::leader_of;
pub(crate) use self::fixtures::{Env, Lc, NAMESPACE, SHARD, panicking_waker, simulate};
pub(super) use self::requests::entries;
pub(crate) use self::requests::{
    add_follower, add_observer, become_leader, become_leader_request, become_leader_with,
    capture_logs, capture_logs_at, follower_head, freeze, get, new_term, new_term_with_features,
    read_all, write,
};
