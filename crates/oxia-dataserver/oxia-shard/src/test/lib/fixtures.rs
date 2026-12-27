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

//! What the tests ask a shard.

use std::rc::Rc;

use oxia_async::CancellationToken;
use roble::Fs;

use crate::{DirectorConfig, LeaderCount, Shard};

/// The shard `id` of `namespace`, with `config`, which no director holds: its close alone ends it.
pub(crate) fn new_shard<F: Fs, R>(
    id: i64,
    namespace: &str,
    config: DirectorConfig<F, R>,
) -> Shard<F, R> {
    Shard::new(CancellationToken::new(), id, namespace, Rc::new(config))
}

/// Counts one more shard among the `leaders` of a slot, until what this returns is dropped.
pub fn count_leader(leaders: &LeaderCount) -> impl Sized + use<> {
    leaders.count_one()
}
