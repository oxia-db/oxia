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
mod observers;
mod recovery;
mod requests;
mod status;
mod term;
mod write;

mod notifications;
mod read;
mod secondary_index_get;
mod secondary_index_scan;

#[allow(unused_imports, reason = "the tests of the next parts use the rest")]
pub(super) use self::fixtures::leader_of;
#[allow(unused_imports, reason = "the tests of the next parts use the rest")]
pub(crate) use self::fixtures::{Env, Lc, NAMESPACE, SHARD, panicking_waker, simulate};
#[allow(unused_imports, reason = "the tests of the next parts use the rest")]
pub(super) use self::requests::entries;
#[allow(unused_imports, reason = "the tests of the next parts use it")]
pub(crate) use self::requests::read_all;
#[allow(unused_imports, reason = "the tests of the next parts use the rest")]
pub(crate) use self::requests::{
    add_follower, add_observer, become_leader, become_leader_request, become_leader_with,
    capture_logs, capture_logs_at, follower_head, freeze, get, new_term, new_term_with_features,
    write,
};
