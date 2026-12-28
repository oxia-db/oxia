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

//! A whole coordinator over the fixtures of its slot.

use oxia_async::CancellationToken;
use oxia_coord_config::Config;
use oxia_coord_ctl::rpc::CoordinationProvider;
use oxia_coord_ctl::rpc::tests::FakeDataServers;
use oxia_coord_metadata::{MemoryProvider, MetadataProvider};
pub(crate) use oxia_coord_slot::tests::fixtures::{
    Fixture, NAME, Running, check_health, connect, eventually, is_free, namespace, serving_status,
};
use oxia_lifecycle::Lifecycle;

use crate::Coordinator;
use crate::error::ServerError;

/// The coordinator of `config`, in the context `ctx`, on the documents of the `fixture`, whose data servers
/// are scripted.
pub(crate) fn new_coordinator(
    fixture: &Fixture,
    ctx: CancellationToken,
    config: Config,
) -> Coordinator<MemoryProvider, FakeDataServers> {
    let store = fixture.store.clone();
    Coordinator::with_providers(
        ctx,
        config,
        move |_, config| Ok(MemoryProvider::new(&store, &config.name)),
        |_, _| FakeDataServers::default(),
    )
}

/// Runs `coordinator` until it ends, and closes it, as a binary does.
pub(crate) async fn run<P: MetadataProvider, C: CoordinationProvider>(
    mut coordinator: Coordinator<P, C>,
) -> Result<(), ServerError> {
    coordinator.bootstrap().await?;
    coordinator.close().await
}

/// Runs the coordinator that `new` makes from its context and `config`, once its ports answer.
pub(crate) async fn boot<P: MetadataProvider, C: CoordinationProvider>(
    config: Config,
    new: impl FnOnce(CancellationToken, Config) -> Coordinator<P, C>,
) -> Running<ServerError> {
    oxia_coord_slot::tests::fixtures::boot(config, |ctx, config| run(new(ctx, config))).await
}
