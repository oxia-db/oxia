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

//! The configuration of a coordinator, from `oxiad/coordinator/option`: the keys of its file, their
//! defaults and their checks.
//!
//! As in Go, a value that isn't set is the zero value of its key, and its default replaces it: a key
//! that is empty has its default too.
//!
//! A coordinator is given a [`CoordinatorConfig`]: a [`Config`], which never changes, or that of a
//! file, which the coordinator follows.
//!
//! The keys are those since Oxia 0.17. The former ones, which Go still takes, are refused: `server.admin`,
//! `cluster.configPath`, `metadata.file.path` and `metadata.kubernetes.configMapName`. The provider `raft` isn't
//! there yet, nor are its keys, which are ignored, as any key that the coordinator doesn't know.

mod config;
mod controller;
mod coordinator;
pub mod error;
mod file;
mod metadata;
mod observability;
mod server;
mod watch;

pub use self::config::Config;
pub use self::controller::ControllerConfig;
pub use self::coordinator::{ConfigFile, CoordinatorConfig};
pub use self::file::FileConfig;
pub use self::metadata::{
    KubernetesConfig, MetadataConfig, PROVIDER_CONFIGMAP, PROVIDER_FILE, PROVIDER_MEMORY,
};
pub use self::observability::ObservabilityConfig;
pub use self::server::{DEFAULT_INTERNAL_PORT, DEFAULT_PUBLIC_PORT, ServerConfig};
pub use self::watch::watch_config;

#[cfg(test)]
#[path = "test/lib/mod.rs"]
mod tests;
