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

use oxia_dsdp::rpc::ReplicationRpcProvider;
use roble::FileFs;

use super::*;

/// The logs cache their entries in the memory of `storage.wal.cacheSizeMB`,
/// of which each core keeps a part, or none when there is too little. Not in
/// Go.
#[test]
fn test_slot_factory_sizes_the_cache_of_the_logs() {
    let mut options = Options::default();
    options.storage.wal.cache_size_mb = 3;
    let new_rpc = |_: &Runtime, _| ReplicationRpcProvider::new(None, String::new);
    let factory = SlotFactory::new(options, FileFs, Box::new(new_rpc));
    let permits = &factory.permits;
    assert_eq!(permits.memory_limit(), 3 << 20);
    let buffer = slot_buffer(permits);
    assert!(permits.used() > 0);
    drop(buffer);

    let tiny = Permits::new(1024);
    let _buffer = slot_buffer(&tiny);
    assert_eq!(tiny.used(), 0);
}
