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

//! What the coordinator serves on its ports: the [admin API](AdminService) on the public one, from
//! `management_server.go`, and the [health](HealthService) on both.

mod admin;
mod data_servers;
mod error;
mod health;
mod namespaces;
mod shards;

pub(crate) use self::admin::AdminService;
pub(crate) use self::health::HealthService;

#[cfg(test)]
#[path = "../test/handler/mod.rs"]
mod tests;
