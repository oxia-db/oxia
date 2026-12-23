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

//! What comes into the inbox of a core of the server, through the inboxes of
//! [`oxia_stream::inbox`].

use std::sync::Arc;

use oxia_dsapi::assignment::Assignments;
use oxia_stream::stream::Letter;
use tokio::sync::oneshot;

use super::table::Update;

pub use oxia_stream::inbox::{Inbox, Sender, inbox};

/// What comes into the inbox of a core.
#[derive(Debug)]
pub enum ToCore {
    /// From another core: something of a stream between the two.
    Stream(Letter),
    /// From the control thread: what it tells the core of the table of the
    /// shards.
    Shards(Update),
    /// From the control thread: a new version of the assignments, which all
    /// the cores share.
    Assignments(Arc<Assignments>),
    /// From the control thread: a handshake has bound the server to an
    /// instance, which it does once.
    Bound {
        /// The id of the instance.
        instance_id: String,
        /// Tells the control thread that the core has it.
        done: oneshot::Sender<()>,
    },
}

impl From<Letter> for ToCore {
    fn from(letter: Letter) -> Self {
        ToCore::Stream(letter)
    }
}
