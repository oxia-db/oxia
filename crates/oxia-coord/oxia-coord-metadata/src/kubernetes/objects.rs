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

//! What the API server sends, but for the Lease.

use std::collections::BTreeMap;

use serde::Deserialize;

/// A `ConfigMap`.
#[derive(Debug, Deserialize)]
pub(super) struct ConfigMap {
    pub metadata: ObjectMeta,
    #[serde(default)]
    pub data: BTreeMap<String, String>,
}

/// An object without what it holds, as the API server answers a write and sends an event.
#[derive(Debug, Deserialize)]
pub(super) struct PartialObject {
    pub metadata: ObjectMeta,
}

/// What each object of Kubernetes has.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ObjectMeta {
    /// Another one after each change of the object.
    pub resource_version: String,
}

/// An event of a watch.
#[derive(Debug, Deserialize)]
pub(super) struct WatchEvent {
    /// `ADDED`, `MODIFIED`, `DELETED` or `ERROR`.
    #[serde(rename = "type")]
    pub kind: String,
    /// What went wrong, in an `ERROR`.
    #[serde(default)]
    pub object: Status,
}

/// Why the API server refuses a request.
#[derive(Debug, Default, Deserialize)]
pub(super) struct Status {
    #[serde(default)]
    pub message: String,
}
