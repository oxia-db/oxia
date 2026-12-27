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

//! The sessions of a leader, from `session_manager.go` and `session.go`: the [`Sessions`] of its
//! term. It creates them, keeps them alive and closes them, as their clients ask, and expires those
//! whose client no longer does.
//!
//! The [live] ones are in memory, and each has a [record](records) in the database, with its
//! metadata: `Sessions` has the quorum write it as it creates a session, whose id is the offset of
//! the entry, and delete it once the session ends, which deletes its ephemeral records. A new
//! leader restores the sessions that its database holds.
//!
//! The calls change the live ones directly, on the thread of the shard. What waits for the quorum
//! is in a task of the sessions, which finishes what it starts though the client goes away
//! meanwhile. The [expiry] is the only loop: it sleeps until the next deadline.

mod expiry;
mod live;
mod records;
mod session;
mod sessions;

#[cfg(test)]
pub(crate) use self::session::MIN_SESSION_TIMEOUT;
pub(crate) use self::sessions::Sessions;

#[cfg(test)]
#[path = "../../../test/state/leader/session/mod.rs"]
pub(crate) mod tests;
