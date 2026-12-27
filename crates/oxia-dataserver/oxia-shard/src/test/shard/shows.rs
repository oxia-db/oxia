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

//! The tests of what a shard has, before its files open.

use fanwal::{Buffer, Permits};
use oxia_db::{Factory, FactoryConfig};
use roble::sim::SimFs;

use crate::LogConfig;
use crate::replication::tests::FakeReplicationProvider;
use crate::shard::*;
use crate::tests::{count_leader, new_shard};

/// What a part of the shard waits for ends with it, or with the caller, and the error tells which.
#[test]
fn a_shard_says_why_a_wait_was_interrupted() {
    let config = DirectorConfig {
        databases: Rc::new(Factory::new(SimFs::new(), FactoryConfig::default())),
        log_config: LogConfig::default(),
        log_buffer: Buffer::new(&Permits::new(16 << 20)).unwrap(),
        replication_provider: Rc::<FakeReplicationProvider>::default(),
        checksum_interval: None,
    };
    let shard = new_shard(3, "default", config);
    assert_eq!(format!("{shard:?}"), "Shard { id: 3, .. }");
    assert!(matches!(shard.interrupted(), ShardError::Cancelled));
    shard.inner.tasks.ctx().cancel();
    assert!(matches!(shard.clone().interrupted(), ShardError::Closed));
}

/// The leaders of a slot count for as long as they lead.
#[test]
fn a_slot_counts_the_shards_that_lead() {
    let leaders = crate::LeaderCount::default();
    let counted = count_leader(&leaders);
    assert_eq!(leaders.get(), 1);
    drop(counted);
    assert_eq!(leaders.clone().get(), 0);
}
