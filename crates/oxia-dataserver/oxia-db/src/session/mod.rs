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

//! The sessions of the clients, as the database stores them: the key of each, whose record holds
//! its metadata, and the shadow keys of its ephemeral records, which name those to delete once the
//! session ends. The live sessions, and their timeouts, are the leader's.

pub(crate) mod keys;
mod read;
mod write;

pub use self::keys::session_key;
pub use self::read::{StoredSession, StoredSessions};
pub(crate) use self::write::{delete_shadow_key, on_delete, on_put};
