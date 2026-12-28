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

//! The controller of a shard: what its changes work with.

use std::rc::Rc;
use std::time::Duration;

use super::metrics::ShardMetrics;

/// How long a [`ShardController`] waits.
#[derive(Clone, Copy, Debug)]
pub struct ShardPeriods {
    /// For the members that haven't answered yet once an election has fenced a quorum.
    pub fence_grace: Duration,
}

/// The controller of one shard, as Go's `shard.Controller`.
pub struct ShardController<C> {
    pub(super) shard: i64,
    pub(super) periods: ShardPeriods,
    pub(super) provider: Rc<C>,
    pub(super) metrics: ShardMetrics,
}
