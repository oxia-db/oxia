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

//! The tests of what the data slots start from.

use oxia_ds_shard::replication::ReplicationProviderFactory;
use roble::FileFs;

use super::*;

/// The leaders record their checksums as often as the configuration says, or never.
#[test]
fn test_data_slot_config_takes_the_interval_of_the_checksums() {
    for (seconds, expected) in [(300, Some(Duration::from_secs(300))), (-1, None)] {
        let mut config = Config::default();
        config.scheduler.checksum.interval = oxia_yaml::Duration::from_secs(seconds);
        let factory = ReplicationProviderFactory::default();
        let slot_config = DataSlotConfig::new(config, FileFs, factory);
        assert_eq!(slot_config.checksum_interval, expected);
    }
}

/// The logs show how many slots there are, and nothing of the file system.
#[test]
fn test_data_slot_config_debug() {
    let mut config = Config::default();
    config.fill_defaults();
    let slot_config = DataSlotConfig::new(config, FileFs, ReplicationProviderFactory::default());
    let expected = format!(
        "DataSlotConfig {{ data_slots: {}, .. }}",
        slot_config.data_slots
    );
    assert_eq!(format!("{slot_config:?}"), expected);
}
