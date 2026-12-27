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
//!
//! A server is given a [`DataServerConfig`]: a [`Config`], which never changes, or that of a file,
//! which the server follows. One without a coordinator is given its [`InitialShards`] too.

mod config;
mod dataserver;
pub mod error;
mod feature_flags;
mod initial_shards;
mod observability;
mod replication;
mod scheduler;
mod server;
mod storage;

pub use self::config::Config;
pub use self::dataserver::{ConfigFile, DataServerConfig};
pub use self::feature_flags::FeatureFlagsConfig;
pub use self::initial_shards::InitialShards;
pub use self::observability::ObservabilityOptions;
pub use self::replication::ReplicationConfig;
pub use self::scheduler::{ChecksumSchedulerConfig, SchedulerConfig};
pub use self::server::{DEFAULT_INTERNAL_PORT, DEFAULT_PUBLIC_PORT, GrpcPortConfig, ServerConfig};
pub use self::storage::{
    DEFAULT_WAL_CACHE_SIZE_BYTES, DatabaseConfig, NotificationConfig, StorageConfig, WalConfig,
};
