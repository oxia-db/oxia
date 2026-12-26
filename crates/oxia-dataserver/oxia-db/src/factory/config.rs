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

use std::path::PathBuf;

/// The directory of the databases when the configuration gives none.
const DEFAULT_DATA_DIR: &str = "data";

/// The size of the block cache when the configuration gives none, in MiB.
const DEFAULT_CACHE_SIZE_MB: usize = 100;

/// How the databases of a [`Factory`](super::Factory) open.
#[derive(Clone, Debug)]
pub struct FactoryConfig {
    /// The directory of the databases: the one of a shard is in
    /// `<data_dir>/<namespace>/shard-<id>`.
    pub data_dir: PathBuf,
    /// The size of the block cache that the databases share, in MiB.
    pub cache_size_mb: usize,
}

/// The defaults of Go's `DefaultFactoryOptions`.
impl Default for FactoryConfig {
    fn default() -> Self {
        FactoryConfig {
            data_dir: PathBuf::from(DEFAULT_DATA_DIR),
            cache_size_mb: DEFAULT_CACHE_SIZE_MB,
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

#[cfg(test)]
#[path = "../test/factory/config.rs"]
mod tests;
