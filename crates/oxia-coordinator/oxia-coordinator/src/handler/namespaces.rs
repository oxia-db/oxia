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

//! The calls on the namespaces.

use std::rc::Rc;

use oxia_error::Status;
use oxia_key::validation::validate_namespace;
use oxia_coord_metadata::{Metadata, MetadataProvider};
use oxia_proto::io::oxia::proto::v1::{
    ClusterStatus, CreateNamespaceRequest, CreateNamespaceResponse, DeleteNamespaceRequest,
    DeleteNamespaceResponse, GetNamespaceRequest, GetNamespaceResponse, ListNamespacesResponse,
    Namespace, NamespaceView, PatchNamespaceRequest, PatchNamespaceResponse,
};
use oxia_proto::replication::KeySortingType;

use super::error::{complain, not_found};

#[cfg(test)]
#[path = "../test/handler/namespaces.rs"]
mod tests;

pub(super) async fn create<P: MetadataProvider>(
    metadata: &Rc<Metadata<P>>,
    request: CreateNamespaceRequest,
) -> Result<CreateNamespaceResponse, Status> {
    let namespace = check_namespace(request.namespace.into_option())?;
    let key_sorting = namespace.key_sorting_type();
    let invalid = if namespace.initial_shard_count == 0 {
        Some("namespace initial shard count must be greater than 0")
    } else if namespace.replication_factor == 0 {
        Some("namespace replication factor must be greater than 0")
    } else if key_sorting.is_none_or(|key_sorting| key_sorting == KeySortingType::UNKNOWN) {
        Some(r#"namespace key sorting must be one of "natural" or "hierarchical""#)
    } else if !namespace.anti_affinities.is_empty() {
        Some("namespace anti-affinities cannot be set on create")
    } else {
        None
    };
    if let Some(invalid) = invalid {
        return Err(Status::invalid_argument(invalid));
    }
    let created = metadata.create_namespace(namespace.clone()).await;
    created.map_err(|error| complain("create", &subject(&namespace.name), &error))?;
    Ok(CreateNamespaceResponse {
        namespace: namespace.into(),
        ..Default::default()
    })
}

pub(super) async fn patch<P: MetadataProvider>(
    metadata: &Rc<Metadata<P>>,
    request: PatchNamespaceRequest,
) -> Result<PatchNamespaceResponse, Status> {
    let desired = check_namespace(request.namespace.into_option())?;
    let invalid = if desired.initial_shard_count != 0 {
        Some("namespace initial shard count cannot be patched")
    } else if !desired.key_sorting.is_empty() {
        Some("namespace key sorting cannot be patched")
    } else if !desired.anti_affinities.is_empty() {
        Some("namespace anti-affinities cannot be patched")
    } else {
        None
    };
    if let Some(invalid) = invalid {
        return Err(Status::invalid_argument(invalid));
    }
    let subject = subject(&desired.name);
    let patched = metadata.patch_namespace(desired).await;
    let patched = patched.map_err(|error| complain("patch", &subject, &error))?;
    Ok(PatchNamespaceResponse {
        namespace: patched.into(),
        ..Default::default()
    })
}

pub(super) async fn delete<P: MetadataProvider>(
    metadata: &Rc<Metadata<P>>,
    request: &DeleteNamespaceRequest,
) -> Result<DeleteNamespaceResponse, Status> {
    let name = &request.namespace;
    validate_namespace(name).map_err(|error| Status::invalid_argument(error.to_string()))?;
    let deleted = metadata.delete_namespace(name).await;
    let deleted = deleted.map_err(|error| complain("delete", &subject(name), &error))?;
    Ok(DeleteNamespaceResponse {
        namespace: deleted.into(),
        ..Default::default()
    })
}

pub(super) async fn get<P: MetadataProvider>(
    metadata: &Metadata<P>,
    request: &GetNamespaceRequest,
) -> Result<GetNamespaceResponse, Status> {
    let name = &request.namespace;
    if name.is_empty() {
        return Err(Status::invalid_argument("namespace must not be empty"));
    }
    let subject = subject(name);
    let failed = |error| complain("get", &subject, &error);
    let config = metadata.config().await.map_err(failed)?;
    let namespace = config.namespace(name).ok_or_else(|| not_found(&subject))?;
    let status = metadata.status().await.map_err(failed)?;
    Ok(GetNamespaceResponse {
        namespace: view(namespace, &status).into(),
        ..Default::default()
    })
}

pub(super) async fn list<P: MetadataProvider>(
    metadata: &Metadata<P>,
) -> Result<ListNamespacesResponse, Status> {
    let failed = |error| complain("list", "namespaces", &error);
    let config = metadata.config().await.map_err(failed)?;
    let status = metadata.status().await.map_err(failed)?;
    let namespaces = config.namespaces.iter();
    Ok(ListNamespacesResponse {
        namespaces: namespaces.map(|n| view(n, &status)).collect(),
        ..Default::default()
    })
}

fn subject(name: &str) -> String {
    format!("namespace {name:?}")
}

/// The namespace of a request that changes one, which has to have a name.
fn check_namespace(namespace: Option<Namespace>) -> Result<Namespace, Status> {
    let namespace =
        namespace.ok_or_else(|| Status::invalid_argument("namespace must not be nil"))?;
    validate_namespace(&namespace.name)
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
    Ok(namespace)
}

/// A namespace of the configuration, with its shards, if it has any yet.
fn view(namespace: &Namespace, status: &ClusterStatus) -> NamespaceView {
    let shards = status.namespaces.get(&namespace.name).cloned();
    NamespaceView {
        namespace: namespace.clone().into(),
        namespace_status: shards.unwrap_or_default().into(),
        ..Default::default()
    }
}
