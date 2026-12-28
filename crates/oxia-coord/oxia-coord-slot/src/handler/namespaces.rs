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

//! The namespaces, as the admins see them.

use oxia_proto::io::oxia::proto::v1::{ClusterStatus, Namespace, NamespaceView};

#[cfg(test)]
#[path = "../test/handler/namespaces.rs"]
mod tests;

/// A namespace of the configuration, with its shards, if it has any yet.
fn view(namespace: &Namespace, status: &ClusterStatus) -> NamespaceView {
    let shards = status.namespaces.get(&namespace.name).cloned();
    NamespaceView {
        namespace: namespace.clone().into(),
        namespace_status: shards.unwrap_or_default().into(),
        ..Default::default()
    }
}
