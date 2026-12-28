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

//! The tests of what the data slots share.

use oxia_ds_config::Config;
use oxia_ds_shard::replication::{GrpcReplicationProvider, ReplicationProviderFactory};
use roble::FileFs;

use super::*;

/// The logs of a server cache their entries in the memory of `storage.wal.cacheSizeBytes`, which
/// the slots share, and each slot has a count of its leaders. Not in Go.
#[test]
fn test_shared_state_is_sized_by_the_configuration() {
    let mut config = Config::default();
    config.storage.wal.cache_size_bytes = 3 << 20;
    config.server.cores = 5;
    let factory = ReplicationProviderFactory::<GrpcReplicationProvider>::default();
    let (shared, _) = SharedState::new(
        &DataSlotConfig::new(config, FileFs, factory),
        Arc::default(),
    );
    assert_eq!(shared.log_buffer_permits.memory_limit(), 3 << 20);
    assert_eq!(shared.leaders.len(), 5);
}
