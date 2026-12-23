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
//! What stands in for the coordinator of a standalone server, which leads its
//! shards itself. It is temporary: once the coordinator is written in Rust, a
//! standalone server embeds it, and this module goes, with
//! [`ToData::Lead`](oxia_dsdp::slots::ToData::Lead).

use grpc_compio::server::SlotContext;
use oxia_config::DEFAULT_NAMESPACE;
use oxia_dsdp::assignment::Assignments;
use oxia_dsdp::controller::term::TermConfig;
use oxia_dsdp::rpc::rpc_provider::ReplicationRpc;
use oxia_dsdp::slots::{LeadError, ToData};
use oxia_proto::io::oxia::proto::v1::{
    Int32HashRange, NamespaceShardsAssignment, ShardAssignment, ShardAssignments, ShardKeyRouter,
};
use oxia_proto::replication::KeySortingType;
use roble::Fs;
use tokio::sync::oneshot;

use super::ctl::CtlSlot;
use crate::handler::to_key_sorting;
use crate::sharding::generate_shards;

/// The shards of a standalone server, which leads them from the start.
#[derive(Debug, Clone, Copy)]
pub struct StandaloneShards {
    /// How many shards, from shard 0: 0 is taken as 1, as Go does.
    pub count: u32,
    /// How their keys sort.
    pub key_sorting: KeySortingType,
    /// Whether they keep the notifications of their changes for the clients.
    pub notifications_enabled: bool,
}

/// Why the shards of a standalone server don't lead.
#[derive(Debug, thiserror::Error)]
pub enum StandaloneError {
    /// One of them failed to.
    #[error(transparent)]
    Lead(#[from] LeadError),
    /// A data slot stopped.
    #[error("a data slot stopped")]
    Stopped,
}

impl Default for StandaloneShards {
    /// The shards that `oxia standalone` takes without flags: one, with the
    /// notifications, and the keys in hierarchical order.
    fn default() -> Self {
        StandaloneShards {
            count: 1,
            key_sorting: KeySortingType::HIERARCHICAL,
            notifications_enabled: true,
        }
    }
}

impl StandaloneShards {
    /// The assignments of the server: the namespace `default` with its shards,
    /// as Go's `NewStandaloneShardAssignmentDispatcher`.
    ///
    /// # Panics
    ///
    /// If there are no shards, as Go's.
    #[must_use]
    pub fn build_assignments(&self) -> Assignments {
        let assignments = generate_shards(0, self.count)
            .into_iter()
            .map(|shard| ShardAssignment {
                shard: shard.id,
                shard_boundaries: Some(
                    Int32HashRange {
                        min_hash_inclusive: shard.min,
                        max_hash_inclusive: shard.max,
                        ..Default::default()
                    }
                    .into(),
                ),
                ..Default::default()
            })
            .collect();
        let namespace = NamespaceShardsAssignment {
            assignments,
            shard_key_router: ShardKeyRouter::XXHASH3.into(),
            key_sorting: self.key_sorting.to_key_sorting().into(),
            ..Default::default()
        };
        Assignments::standalone(ShardAssignments {
            namespaces: [(DEFAULT_NAMESPACE.to_owned(), namespace)]
                .into_iter()
                .collect(),
            ..Default::default()
        })
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> CtlSlot<F, R> {
    /// Gives each data slot its part of the `shards`, evenly, has it lead them,
    /// and then gives the slots the assignments, which their public port waits
    /// for.
    ///
    /// # Errors
    ///
    /// The first failure of a slot to lead one of its shards.
    pub async fn init_standalone(
        slot_ctx: &SlotContext<Self>,
        shards: StandaloneShards,
    ) -> Result<(), StandaloneError> {
        let ctl = slot_ctx.local();
        let config = TermConfig {
            notifications_enabled: shards.notifications_enabled,
            key_sorting: to_key_sorting(shards.key_sorting.into()),
            features: Vec::new(),
        };
        let data_slots = ctl.routes.borrow().slots();
        let mut assigned: Vec<_> = data_slots.map(|slot| (slot, Vec::new())).collect();
        for shard in 0..i64::from(shards.count) {
            let owner = ctl.routes.borrow_mut().assign(shard);
            assigned[owner.index()].1.push(shard);
        }
        let mut answers = Vec::with_capacity(assigned.len());
        for (data_slot, shards) in assigned {
            let (reply, answer) = oneshot::channel();
            let lead = ToData::Lead {
                shards,
                config: config.clone(),
                reply,
            };
            let mailbox = slot_ctx.bridge().mailbox(data_slot);
            // Fails, as the answer then does, if the slot has stopped
            let _ = mailbox.mail(lead).await;
            answers.push(answer);
        }
        for answer in answers {
            answer.await.map_err(|_| StandaloneError::Stopped)??;
        }
        ctl.publish(slot_ctx, &shards.build_assignments()).await;
        Ok(())
    }
}

#[cfg(test)]
#[path = "../test/slots/standalone.rs"]
mod tests;
