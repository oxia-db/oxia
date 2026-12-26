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

//! The configuration of a data server, from `oxiad/dataserver/option`: the keys
//! of its file, their defaults and their checks.
//!
//! As in Go, a value that isn't set is the zero value of its key, and its
//! default replaces it: a key that is `0` or empty has its default too.

mod checksum;
mod config;
mod database;
mod dataserver;
mod feature_flags;
mod notification;
mod port;
mod ports;
mod replication;
mod scheduler;
mod standalone;
mod storage;
mod wal;

pub use self::checksum::ChecksumSchedulerConfig;
pub use self::config::Config;
pub use self::database::DatabaseConfig;
pub use self::dataserver::DataServerConfig;
pub use self::feature_flags::FeatureFlagsConfig;
pub use self::notification::NotificationConfig;
pub use self::port::PortConfig;
pub use self::ports::PortsConfig;
pub use self::replication::ReplicationConfig;
pub use self::scheduler::SchedulerConfig;
pub use self::standalone::StandaloneShards;
pub use self::storage::StorageConfig;
pub use self::wal::{DEFAULT_WAL_CACHE_SIZE_MB, WalConfig};
