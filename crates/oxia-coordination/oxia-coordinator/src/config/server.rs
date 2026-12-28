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

//! The section `server` of the configuration: the ports of a coordinator.

use oxia_rpc::server::GrpcPortConfig;
use oxia_yaml::null_as_default;
use serde::Deserialize;

use crate::error::CoordinatorError;

#[cfg(test)]
#[path = "../test/config/server.rs"]
mod tests;

/// The port of the admin API by default.
pub const DEFAULT_PUBLIC_PORT: u16 = 6651;

/// The port of the health checks by default.
pub const DEFAULT_INTERNAL_PORT: u16 = 6649;

/// The ports of a coordinator, as Go's `ServerOptions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(try_from = "ServerKeys")]
pub struct ServerConfig {
    /// The port of the admin API, whose deprecated key is `admin`.
    pub public: GrpcPortConfig,
    /// The port of the health checks.
    pub internal: GrpcPortConfig,
}

/// The keys of a [`ServerConfig`].
#[derive(Default, Deserialize)]
#[serde(default)]
struct ServerKeys {
    public: Option<GrpcPortConfig>,
    admin: Option<GrpcPortConfig>,
    #[serde(deserialize_with = "null_as_default")]
    internal: GrpcPortConfig,
}

impl TryFrom<ServerKeys> for ServerConfig {
    type Error = CoordinatorError;

    fn try_from(keys: ServerKeys) -> Result<Self, CoordinatorError> {
        if keys.public.is_some() && keys.admin.is_some() && keys.public != keys.admin {
            return Err(CoordinatorError::KeyConflict {
                key: "server.public",
                deprecated: "server.admin",
            });
        }
        Ok(ServerConfig {
            public: keys.public.or(keys.admin).unwrap_or_default(),
            internal: keys.internal,
        })
    }
}

impl ServerConfig {
    pub(super) fn merge(&mut self, other: Self) {
        let Self { public, internal } = other;
        self.public.merge(public);
        self.internal.merge(internal);
    }

    pub(super) fn fill_defaults(&mut self) {
        self.public.fill_defaults(DEFAULT_PUBLIC_PORT);
        self.internal.fill_defaults(DEFAULT_INTERNAL_PORT);
    }
}
