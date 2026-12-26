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

//! The ports of a data server, and its cores.

use std::num::NonZeroUsize;

use oxia_yaml::{fill_unset, null_as_default};
use serde::Deserialize;

use super::PortConfig;

#[cfg(test)]
#[path = "../test/config/ports.rs"]
mod tests;

/// The ports of a data server, as Go's `ServerOptions`, and its cores.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct PortsConfig {
    /// The port of the clients.
    #[serde(deserialize_with = "null_as_default")]
    pub public: PortConfig,
    /// The port of the coordinator and of the other data servers.
    #[serde(deserialize_with = "null_as_default")]
    pub internal: PortConfig,
    /// The number of cores that serve the ports and run the shards, each with a
    /// data slot, which Go doesn't have (D15). When it isn't set, the CPU limit
    /// of the process's cgroup, rounded up, else the number of CPUs that the
    /// process may run on.
    #[serde(deserialize_with = "null_as_default")]
    pub cores: usize,
}

impl PortsConfig {
    pub(super) fn merge(&mut self, other: Self) {
        let Self {
            public,
            internal,
            cores,
        } = other;
        self.public.merge(public);
        self.internal.merge(internal);
        fill_unset(&mut self.cores, cores);
    }

    /// The number of cores: as set, else the default.
    pub fn cores(&self) -> NonZeroUsize {
        NonZeroUsize::new(self.cores).unwrap_or_else(default_cores)
    }
}

/// The number of cores by default (D15): the CPU limit of the process's
/// cgroup, rounded up, else the number of CPUs that it may run on.
fn default_cores() -> NonZeroUsize {
    NonZeroUsize::new(num_cpus::get()).unwrap_or(NonZeroUsize::MIN)
}
