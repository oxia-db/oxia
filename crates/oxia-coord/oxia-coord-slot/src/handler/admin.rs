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

//! `OxiaAdmin`, the service of the admins, on the public port, as Go's `ManagementServer`.

use std::rc::Rc;

use buffa::Message;
use bytes::Bytes;
use grpc_compio::{Request, Response};
use oxia_coord_ctl::rpc::CoordinationProvider;
use oxia_coord_metadata::MetadataProvider;
use oxia_error::Status;
use oxia_proto::io::oxia::proto::v1::{
    CreateDataServerRequest, CreateNamespaceRequest, DeleteDataServerRequest,
    DeleteNamespaceRequest, DrainedDataServerRequest, GetDataServerRequest, GetNamespaceRequest,
    ListDataServersRequest, ListNamespacesRequest, PatchDataServerRequest, PatchNamespaceRequest,
    SplitShardRequest,
};
use oxia_proto::services::admin::oxia_admin_server::OxiaAdmin;

use super::{data_servers, namespaces, shards};
use crate::leadership::Leadership;

#[cfg(test)]
#[path = "../test/handler/admin.rs"]
mod tests;

/// The admin service of the coordinator. While the coordinator doesn't lead, it sends each call to the one
/// that does, if that one is known.
pub(crate) struct AdminService<P: MetadataProvider, C: CoordinationProvider>(Rc<Leadership<P, C>>);

impl<P: MetadataProvider, C: CoordinationProvider> AdminService<P, C> {
    pub(crate) fn new(leadership: Rc<Leadership<P, C>>) -> Self {
        AdminService(leadership)
    }
}

impl<P: MetadataProvider, C: CoordinationProvider> OxiaAdmin for AdminService<P, C> {
    async fn list_data_servers(
        &self,
        _: Request<ListDataServersRequest>,
    ) -> Result<Response<Bytes>, Status> {
        let cluster = self.0.cluster().await?;
        let listed = data_servers::list(&self.0.metadata, &cluster).await?;
        Ok(Response::new(listed.encode_to_bytes()))
    }

    async fn get_data_server(
        &self,
        request: Request<GetDataServerRequest>,
    ) -> Result<Response<Bytes>, Status> {
        let cluster = self.0.cluster().await?;
        let request = request.into_inner();
        let found = data_servers::get(&self.0.metadata, &cluster, &request).await?;
        Ok(Response::new(found.encode_to_bytes()))
    }

    async fn create_data_server(
        &self,
        request: Request<CreateDataServerRequest>,
    ) -> Result<Response<Bytes>, Status> {
        let cluster = self.0.cluster().await?;
        let request = request.into_inner();
        let created = data_servers::create(&self.0.metadata, &cluster, request).await?;
        Ok(Response::new(created.encode_to_bytes()))
    }

    async fn patch_data_server(
        &self,
        request: Request<PatchDataServerRequest>,
    ) -> Result<Response<Bytes>, Status> {
        self.0.cluster().await?;
        let patched = data_servers::patch(&self.0.metadata, request.into_inner()).await?;
        Ok(Response::new(patched.encode_to_bytes()))
    }

    async fn delete_data_server(
        &self,
        request: Request<DeleteDataServerRequest>,
    ) -> Result<Response<Bytes>, Status> {
        self.0.cluster().await?;
        let deleted = data_servers::delete(&self.0.metadata, &request.into_inner()).await?;
        Ok(Response::new(deleted.encode_to_bytes()))
    }

    async fn drained_data_server(
        &self,
        request: Request<DrainedDataServerRequest>,
    ) -> Result<Response<Bytes>, Status> {
        let cluster = self.0.cluster().await?;
        let confirmed = data_servers::confirm_drained(&cluster, &request.into_inner()).await?;
        Ok(Response::new(confirmed.encode_to_bytes()))
    }

    async fn create_namespace(
        &self,
        request: Request<CreateNamespaceRequest>,
    ) -> Result<Response<Bytes>, Status> {
        self.0.cluster().await?;
        let created = namespaces::create(&self.0.metadata, request.into_inner()).await?;
        Ok(Response::new(created.encode_to_bytes()))
    }

    async fn patch_namespace(
        &self,
        request: Request<PatchNamespaceRequest>,
    ) -> Result<Response<Bytes>, Status> {
        self.0.cluster().await?;
        let patched = namespaces::patch(&self.0.metadata, request.into_inner()).await?;
        Ok(Response::new(patched.encode_to_bytes()))
    }

    async fn delete_namespace(
        &self,
        request: Request<DeleteNamespaceRequest>,
    ) -> Result<Response<Bytes>, Status> {
        self.0.cluster().await?;
        let deleted = namespaces::delete(&self.0.metadata, &request.into_inner()).await?;
        Ok(Response::new(deleted.encode_to_bytes()))
    }

    async fn get_namespace(
        &self,
        request: Request<GetNamespaceRequest>,
    ) -> Result<Response<Bytes>, Status> {
        self.0.cluster().await?;
        let found = namespaces::get(&self.0.metadata, &request.into_inner()).await?;
        Ok(Response::new(found.encode_to_bytes()))
    }

    async fn list_namespaces(
        &self,
        _: Request<ListNamespacesRequest>,
    ) -> Result<Response<Bytes>, Status> {
        self.0.cluster().await?;
        let listed = namespaces::list(&self.0.metadata).await?;
        Ok(Response::new(listed.encode_to_bytes()))
    }

    async fn split_shard(
        &self,
        request: Request<SplitShardRequest>,
    ) -> Result<Response<Bytes>, Status> {
        let cluster = self.0.cluster().await?;
        let split = shards::split(&cluster, &request.into_inner()).await?;
        Ok(Response::new(split.encode_to_bytes()))
    }
}
