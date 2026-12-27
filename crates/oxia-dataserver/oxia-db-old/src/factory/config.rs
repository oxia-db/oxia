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

//! The configuration of the databases of a data slot.

use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use opentelemetry::metrics::MeterProvider;

/// The directory of the databases when the configuration gives none.
const DEFAULT_DATA_DIR: &str = "data";

/// The size of the block cache when the configuration gives none, in MiB.
const DEFAULT_CACHE_SIZE_MB: usize = 100;

/// How long the reads in progress get to end as their database closes, by default.
const DEFAULT_CLOSE_GRACE: Duration = Duration::from_secs(5);

/// How the databases of a [`Factory`](super::Factory) open, and close.
#[derive(Clone)]
pub struct FactoryConfig {
    /// The directory of the databases: the one of a shard is in
    /// `<data_dir>/<namespace>/shard-<id>`.
    pub data_dir: PathBuf,
    /// The size of the block cache that the databases share, in MiB.
    pub cache_size_mb: usize,
    /// How long a database keeps its notifications: it trims those past it, every tenth of it,
    /// within 500 ms and 5 minutes.
    pub notifications_retention: Duration,
    /// How long a database that closes waits for the reads in progress of the clients before it
    /// ends those left. A client that still reads gets all of its results. One that takes no more
    /// of them would hold it up for ever.
    pub close_grace: Duration,
    /// What exports roble's metrics (D21), if anything: those of the store of each database, with
    /// the labels that Go gives the metrics of a shard, and those of the cache that they share,
    /// without labels, so that the caches of the slots add up. Without one, the stores record
    /// none, and read no clock for them.
    ///
    /// roble records them with nanometer, which exports a metric through the first provider in the
    /// process that it was created with: the factories of a process have to share one. Only the
    /// counters and the up-down counters go through the provider: the histograms, the latencies
    /// among them, go out through `nanometer::Producer`, which the caller registers on its reader.
    /// Without it, they are recorded and not exported.
    pub meter_provider: Option<Arc<dyn MeterProvider + Send + Sync>>,
}

/// The defaults of Go's `DefaultFactoryOptions`, and of its `storage.notification.retention`. In Go,
/// a database that closes waits for the reads however long they take.
impl Default for FactoryConfig {
    fn default() -> Self {
        FactoryConfig {
            data_dir: PathBuf::from(DEFAULT_DATA_DIR),
            cache_size_mb: DEFAULT_CACHE_SIZE_MB,
            notifications_retention: Duration::from_secs(60 * 60),
            close_grace: DEFAULT_CLOSE_GRACE,
            meter_provider: None,
        }
    }
}

impl FactoryConfig {
    /// Sets the directory and the cache size, when they are empty or zero, to their defaults.
    pub(super) fn ensure_defaults(&mut self) {
        if self.data_dir.as_os_str().is_empty() {
            self.data_dir = PathBuf::from(DEFAULT_DATA_DIR);
        }
        if self.cache_size_mb == 0 {
            self.cache_size_mb = DEFAULT_CACHE_SIZE_MB;
        }
    }
}

// Written out rather than derived: a meter provider has nothing worth printing
// but whether there is one.
impl fmt::Debug for FactoryConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FactoryConfig")
            .field("data_dir", &self.data_dir)
            .field("cache_size_mb", &self.cache_size_mb)
            .field("notifications_retention", &self.notifications_retention)
            .field("close_grace", &self.close_grace)
            .field("metered", &self.meter_provider.is_some())
            .finish()
    }
}

#[cfg(test)]
#[path = "../test/factory/config.rs"]
mod tests;
