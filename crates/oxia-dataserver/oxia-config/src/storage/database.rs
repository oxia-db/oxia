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

//! The databases of the shards.

use std::path::PathBuf;

use oxia_yaml::{fill_unset, null_as_default};
use serde::Deserialize;

/// The databases of the shards, as Go's `DatabaseOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct DatabaseConfig {
    /// The directory of the databases, and of the `MANIFEST`.
    #[serde(deserialize_with = "null_as_default")]
    pub dir: PathBuf,
    /// The size of the cache of the blocks, in MiB.
    #[serde(rename = "readCacheSizeMB", deserialize_with = "null_as_default")]
    pub read_cache_size_mb: i64,
}

impl DatabaseConfig {
    pub(super) fn merge(&mut self, other: Self) {
        let Self {
            dir,
            read_cache_size_mb,
        } = other;
        fill_unset(&mut self.dir, dir);
        fill_unset(&mut self.read_cache_size_mb, read_cache_size_mb);
    }

    /// Gives the keys that aren't set their default, as Go's `WithDefault`.
    pub(super) fn fill_defaults(&mut self) {
        if self.dir.as_os_str().is_empty() {
            self.dir = PathBuf::from("./data/db");
        }
        if self.read_cache_size_mb == 0 {
            self.read_cache_size_mb = 100;
        }
    }
}
