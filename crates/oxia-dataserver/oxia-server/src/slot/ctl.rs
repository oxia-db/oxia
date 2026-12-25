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

//! The ctl slot of the server.

use std::fmt;
use std::marker::PhantomData;

use grpc_compio::server::{Bridged, Mailbox, SlotContext};
use oxia_ctl::manifest::Manifest;
use oxia_ctl::{Ctl, ToCtl};
use oxia_shard::rpc::ReplicationRpc;
use roble::Fs;

use super::Data;

#[cfg(test)]
#[path = "../test/slot/ctl.rs"]
mod tests;

/// The slot that runs the [`Ctl`] of the server, whose messages it passes over the bridge to
/// the data slots. They expect it to be the slot 0 of its set.
pub(crate) struct CtlSlot<F: Fs, R> {
    ctl: Ctl<F>,
    /// The type of the calls of the data slots' leaders, which the bridge
    /// names.
    rpc: PhantomData<fn() -> R>,
}

impl<F: Fs, R> CtlSlot<F, R> {
    /// The ctl slot of a server of `data_slots`, with its `manifest`, if it isn't standalone.
    pub(crate) fn new(data_slots: usize, manifest: Option<Manifest<F>>) -> Self {
        CtlSlot {
            ctl: Ctl::new(data_slots, manifest),
            rpc: PhantomData,
        }
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Mailbox for CtlSlot<F, R> {
    type Message = ToCtl;

    async fn on_message(&self, slot_ctx: &SlotContext<Self>, message: ToCtl) {
        let mail = async |data_slot, message| {
            // Fails for a slot that has stopped, as the server closes
            let _ = slot_ctx.bridge().mailbox(data_slot).mail(message).await;
        };
        self.ctl.handle(message, mail).await;
    }

    async fn on_shutdown(&self, _: &SlotContext<Self>) {
        self.ctl.close();
    }
}

impl<F: Fs + 'static, R: ReplicationRpc + 'static> Bridged for CtlSlot<F, R> {
    type Peer = Data<F, R>;
}

impl<F: Fs, R> fmt::Debug for CtlSlot<F, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("CtlSlot").field(&self.ctl).finish()
    }
}
