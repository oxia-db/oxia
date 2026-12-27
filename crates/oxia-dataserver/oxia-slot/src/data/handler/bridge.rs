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

//! The messages of a data slot ([`ToData`]), which the ctl slot sends over the bridge of the slots.

use oxia_shard::ShardDirector;

use crate::data::{DataSlot, Lead, Left, ToData};
use crate::initial::lead_shards;

impl<D: ShardDirector + 'static> DataSlot<D> {
    /// Handles a message of the ctl slot.
    pub(in crate::data) async fn handle_message(&self, message: ToData) {
        match message {
            ToData::Left(Left { shard }) => {
                self.count_left();
                self.others.borrow_mut().remove(&shard);
            }
            ToData::Lead(Lead {
                shards,
                initial_shards,
                reply,
            }) => {
                let leading = lead_shards(&**self.director(), shards, initial_shards);
                // A start that is cancelled doesn't wait for the shards that still open: the
                // stop of the slot closes them
                if let Some(led) = self.tasks().ctx().run_until_cancelled(leading).await {
                    // The ctl slot may have stopped
                    let _ = reply.send(led);
                }
            }
        }
    }
}
