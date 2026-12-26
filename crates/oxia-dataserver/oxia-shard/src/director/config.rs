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

//! What the director of a data slot is made from.

use std::rc::Rc;
use std::time::Duration;

use fanwal::Buffer;
use oxia_db::kvstore;
use oxia_rt::Runtime;
use roble::Fs;

use crate::wal::WalOptions;

/// What a [`Director`](super::Director) is made from, which its shards run with.
#[derive(Debug)]
pub struct DirectorConfig<F: Fs, R> {
    /// Runs the tasks of the shards, on the thread of their slot.
    pub runtime: Runtime,
    /// Opens the databases of the shards.
    pub kv_factory: Rc<kvstore::Factory<F>>,
    /// Where the logs of the shards are, and the size of their segments.
    pub wal_options: WalOptions,
    /// The cache of the entries of the logs, one for the slot.
    pub wal_buffer: Buffer,
    /// The calls of the leaders to their followers.
    pub rpc: Rc<R>,
    /// How often a leader has the members of its shard record the checksums of their databases,
    /// or none if it doesn't.
    pub checksum_interval: Option<Duration>,
}
