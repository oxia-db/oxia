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

//! The start of the ctl slot.

use std::sync::Arc;

use grpc_compio::server::{Slot, SlotContext, SlotHandle};
use oxia_async::{CancellationToken, Publisher};
use oxia_ctl::Assignments;
use oxia_ctl::manifest::Manifest;
use oxia_shard::ShardDirector;

use super::CtlSlot;
use super::ctl::FsOf;
use crate::config::DataServerConfig;
use crate::slot::Bridge;

/// The ctl slot of a server, the only one of its set, before it starts: with what it can't do
/// without, the [`manifest`](Self::manifest) apart, which a server that has initial shards
/// doesn't have.
pub(crate) struct CtlSlots<'a, D: ShardDirector + 'static> {
    ctx: CancellationToken,
    config: DataServerConfig,
    data_slots: usize,
    assignments: Publisher<Arc<Assignments>>,
    bridge: &'a Bridge<D>,
    manifest: Option<Manifest<FsOf<D>>>,
}

impl<'a, D: ShardDirector + 'static> CtlSlots<'a, D> {
    /// The ctl slot of a server that has initial shards, in the context `ctx`, which is joined to its
    /// `data_slots` by `bridge`, gives them the `assignments`, and follows the file of `config`.
    pub(crate) fn new(
        ctx: CancellationToken,
        config: DataServerConfig,
        data_slots: usize,
        assignments: Publisher<Arc<Assignments>>,
        bridge: &'a Bridge<D>,
    ) -> Self {
        CtlSlots {
            ctx,
            config,
            data_slots,
            assignments,
            bridge,
            manifest: None,
        }
    }

    /// The same, of a member of a cluster, which `manifest` binds to its instance.
    pub(crate) fn manifest(self, manifest: Manifest<FsOf<D>>) -> Self {
        CtlSlots {
            manifest: Some(manifest),
            ..self
        }
    }
}

impl<D: ShardDirector + 'static> CtlSlots<'_, D>
where
    Manifest<FsOf<D>>: Send,
{
    /// Starts the thread. Its handle comes at once: it is ready once it says so.
    pub(crate) fn bootstrap(self) -> SlotHandle<CtlSlot<D>> {
        let CtlSlots {
            ctx,
            config,
            data_slots,
            assignments,
            bridge,
            manifest,
        } = self;
        Slot::new("ctl")
            .mailbox(move |_: SlotContext| {
                CtlSlot::new(ctx, &config, data_slots, manifest, assignments)
            })
            .bridge(bridge)
            .serve()
    }
}
