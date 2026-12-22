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

//! The tests of the leader controller as a whole, through its API, one file
//! per behavior, with their shared fixtures.

mod apply;
mod close;
#[cfg(compio_sim)]
mod failpoints;
mod fixtures;
mod followers;
mod metrics;
mod notifications;
mod observers;
mod read;
mod recovery;
mod requests;
mod secondary_index_get;
mod secondary_indexes;
mod status;
mod term;
mod write;

pub(super) use self::fixtures::for_each_failing_op;
#[cfg(compio_sim)]
pub(crate) use self::fixtures::simulated;
pub(crate) use self::fixtures::{Env, Lc, NAMESPACE, NoProvider, SHARD, simulate};
pub(super) use self::requests::write;
pub(crate) use self::requests::{
    add_follower, become_leader, capture_logs, freeze, get, new_term, new_term_with_features,
    read_all,
};
