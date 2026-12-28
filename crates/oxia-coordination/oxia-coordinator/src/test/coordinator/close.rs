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

use std::time::{Duration, Instant};

use oxia_metadata::error::MetadataError;
use oxia_metadata::{Document, MemoryProvider, MetadataProvider, Version, Versioned};

use crate::rpc::tests::FakeDataServers;
use crate::tests::fixtures::{Fixture, boot, is_free};
use crate::{CancellationToken, Coordinator, Lifecycle};

/// It frees its ports, and gives up its leadership, without waiting for the next leader to find out.
#[compio::test]
async fn test_coordinator_close() {
    let fixture = Fixture::new();
    let config = fixture.config();
    let coordinator = boot(config.clone(), |ctx, config| {
        fixture.coordinator(ctx, config)
    });
    let coordinator = coordinator.await;
    coordinator.wait_until_it_leads().await;
    let next = MemoryProvider::new(&fixture.store, "coordinator-1");
    assert!(next.leader().is_some());

    coordinator.close().await.unwrap();
    assert_eq!(next.leader(), None);
    for port in [&config.server.public, &config.server.internal] {
        assert!(is_free(&port.bind_address));
    }
}

/// Closing it again does nothing, nor does starting it again.
#[compio::test]
async fn test_coordinator_close_twice() {
    let fixture = Fixture::new();
    let ctx = CancellationToken::new();
    let mut coordinator = fixture.coordinator(ctx.clone(), fixture.config());
    oxia_rt::timeout(Duration::from_millis(50), coordinator.bootstrap())
        .await
        .unwrap_err();
    // It runs: this only waits for its end
    let again = oxia_rt::timeout(Duration::from_millis(5), coordinator.bootstrap());
    again.await.unwrap_err();
    ctx.cancel();
    coordinator.bootstrap().await.unwrap();

    coordinator.close().await.unwrap();
    coordinator.close().await.unwrap();
    coordinator.bootstrap().await.unwrap();
}

/// A coordinator that is dropped closes too, which nothing waits for, and leaves the context of its host.
#[compio::test]
async fn test_coordinator_drop_closes() {
    let fixture = Fixture::new();
    let config = fixture.config();
    let coordinator = boot(config.clone(), |ctx, config| {
        fixture.coordinator(ctx, config)
    });
    let coordinator = coordinator.await;
    let ctx = coordinator.ctx.clone();
    drop(coordinator);
    let start = Instant::now();
    while !is_free(&config.server.public.bind_address) {
        assert!(start.elapsed() < Duration::from_secs(30));
        oxia_rt::sleep(Duration::from_millis(1)).await;
    }
    assert!(!ctx.is_cancelled());
}

/// A coordinator whose slot fails panics, wherever it waits: here a call panics.
#[compio::test]
async fn test_coordinator_panics_once_its_slot_fails() {
    let fixture = Fixture::new();
    let holder = MemoryProvider::new(&fixture.store, "holder");
    holder.become_leader().await.unwrap();
    let store = fixture.store.clone();
    let coordinator = boot(fixture.config(), |ctx, config| {
        Coordinator::with_providers(
            ctx,
            config,
            move |_, config| Ok(BuggyProvider(MemoryProvider::new(&store, &config.name))),
            |_, _| FakeDataServers::default(),
        )
    });
    let coordinator = coordinator.await;
    coordinator.refusal().await.unwrap();
    let ended = coordinator.serving.await;
    let Err(compio::runtime::JoinError::Panicked(panic)) = ended else {
        panic!("{ended:?}");
    };
    let panic = panic.downcast::<String>().unwrap();
    assert!(
        panic.contains("the slot of the coordinator failed"),
        "{panic}"
    );
}

/// One that never leads, and panics as it is asked who does.
struct BuggyProvider(MemoryProvider);

impl MetadataProvider for BuggyProvider {
    async fn load<D: Document>(&self) -> Result<Versioned<D>, MetadataError> {
        self.0.load().await
    }

    async fn store<D: Document>(&self, _: &D, _: &Version) -> Result<Version, MetadataError> {
        unreachable!("it doesn't lead")
    }

    async fn config_changed(&self) {
        self.0.config_changed().await;
    }

    async fn become_leader(&self) -> Result<(), MetadataError> {
        self.0.become_leader().await
    }

    async fn leadership_lost(&self) {
        self.0.leadership_lost().await;
    }

    fn leader(&self) -> Option<String> {
        panic!("a bug")
    }

    async fn close(&self) {
        self.0.close().await;
    }
}
