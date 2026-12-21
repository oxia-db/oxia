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

//! The sessions of a leader, from `session_manager.go`: the session manager,
//! which keeps the sessions of a term alive and restores them when a new
//! leader starts, and what the writes do to the sessions. An ephemeral record,
//! of a session, has a shadow key under the key of its session, which holds
//! the session's metadata, and the deletion of that key, when the session
//! ends, deletes the session's ephemeral records.
//!
//! `Sessions` are the manager of a term, with its writes, through the
//! leader: the put of the key of a new session, whose id is the offset of its
//! entry, and the deletion of the key of a session that ends.
//!
//! The manager records Go's metrics of the sessions: those created, closed
//! and expired, and those live.

mod manager;
mod read;
mod sessions;
mod timeouts;
mod write;

pub use self::manager::{SessionError, SessionManager, validate_session_timeout};
pub use self::read::{StoredSessions, read_sessions};
pub(super) use self::sessions::Sessions;
pub use self::timeouts::{MAX_SESSION_TIMEOUT, MIN_SESSION_TIMEOUT};
pub(super) use self::write::{on_delete, on_put};

#[cfg(test)]
#[path = "../../../test/controller/lead/session_manager/mod.rs"]
pub(crate) mod tests;
