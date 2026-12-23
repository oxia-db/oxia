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
//! The calls that a data server serves on the slot of their shard
//! What stands in for the coordinator of a standalone server, which leads its
//! shards itself. It is temporary: once the coordinator is written in Rust, a
//! standalone server embeds it, and this module goes, with
//! [`ToDp::Lead`](super::ToDp::Lead).

use std::pin::Pin;
use std::rc::Rc;

use grpc_compio::routing::SlotId;
use grpc_compio::server::SlotContext;
use oxia_dscp::assignment::Assignments;
use oxia_dsdp::controller::term::TermConfig;
use oxia_proto::replication::KeySortingType;
use roble::Fs;
use tokio::sync::oneshot;

use super::cp_slot::CpSlot;
use super::messages::ToDp;
use super::shards::{Shard, Shards};
use crate::server::StartError;

/// Closes what the shards of a slot share, once its servers have stopped, as
/// Go's server closes its `ReplicationRpcProvider` last.
pub(crate) type CloseShared = Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = ()>>>>;

/// Leads a shard of a standalone server.
pub(crate) type Lead<S> =
    Box<dyn Fn(Rc<S>, TermConfig) -> Pin<Box<dyn Future<Output = Result<(), StartError>>>>>;

/// The shards of a standalone server, which leads them from the start.
#[derive(Debug, Clone, Copy)]
pub(crate) struct StandaloneShards {
    /// How many shards, from shard 0.
    pub(crate) count: u32,
    /// How their keys sort, which their assignments tell the clients.
    pub(crate) key_sorting: KeySortingType,
}

impl<S: Shard, F: Fs + 'static> CpSlot<S, F> {
    /// Gives each data slot its part of the `shards`, evenly, has it lead them
    /// with `config`, and then gives the slots the assignments, which their
    /// public port waits for.
    ///
    /// # Errors
    ///
    /// The first failure of a slot to lead one of its shards.
    pub(crate) async fn init_standalone(
        &self,
        slot: &SlotContext<Self>,
        shards: StandaloneShards,
        config: &TermConfig,
    ) -> Result<(), StartError> {
        let mut assigned = vec![Vec::new(); self.data_slots as usize];
        for shard in 0..i64::from(shards.count) {
            let owner = self.routes.borrow_mut().assign(shard);
            assigned[owner.index()].push(shard);
        }
        let mut answers = Vec::with_capacity(assigned.len());
        for (data_slot, shards) in (0..).zip(assigned) {
            let (reply, answer) = oneshot::channel();
            let lead = ToDp::Lead {
                shards,
                config: config.clone(),
                reply,
            };
            let mailbox = slot.bridge().mailbox(SlotId::new(data_slot));
            // Fails, as the answer then does, if the slot has stopped
            let _ = mailbox.mail(lead).await;
            answers.push(answer);
        }
        for answer in answers {
            answer.await.unwrap_or(Err(StartError::Stopped))?;
        }
        let assignments = Assignments::standalone(shards.count, shards.key_sorting);
        self.publish(slot, &assignments).await;
        Ok(())
    }
}

/// Leads each shard of `ids`, one of the slot's `shards`, with `lead`, in
/// their order, until one fails.
pub(super) async fn lead<S: Shard>(
    shards: &Rc<Shards<S>>,
    ids: Vec<i64>,
    config: &TermConfig,
    lead: &Lead<S>,
) -> Result<(), StartError> {
    for id in ids {
        let shard = shards.get_or_create(id).ok_or(StartError::Stopped)?;
        lead(shard, config.clone()).await?;
    }
    Ok(())
}
