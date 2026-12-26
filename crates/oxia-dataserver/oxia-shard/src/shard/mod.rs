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

//! A shard on this member, which is an actor: one task alone has its [`ShardState`], the role that
//! the shard has in its term, with what belongs to it. [`ShardRole`] is what a shard does in each
//! of them.
//!
//! - The [`ShardHandle`] is the handle on it, that its [director](crate::ShardDirector) holds:
//!   every call to the shard is a method of it.
//! - Those that change the shard, or that need its database, are messages (`call`) to its main loop
//!   (`actor`), which takes them one at a time, in the order in which they come. A change runs in a
//!   task of its own, with the state of the shard, and gives it back in its next role: the loop never
//!   waits for anything but the next message.
//! - The status doesn't go through the loop, nor wait for a change: it is what the shard
//!   [publishes](Published).
//!
//! The shard closes with its context, which the loop waits for too: the change that is under way
//! ends, then the role, and then the files close.

mod actor;
mod call;
mod env;
mod handle;
mod published;
mod state;
mod status;

use roble::Fs;

pub(crate) use self::env::ShardEnv;
pub use self::handle::ShardHandle;
pub(crate) use self::published::Published;
pub(crate) use self::state::ShardState;
pub use self::status::{Role, ShardStatus};
use crate::error::ShardError;
use crate::files::Files;
use crate::replica::Replica;
use crate::rpc::ReplicationRpc;

/// What a change of a shard gives back: the shard in its next role, or as it was if it
/// refused the change, or none if its files are closed; and the answer to the call.
pub(crate) type Changed<F, R, T> = (Option<ShardState<F, R>>, Result<T, ShardError>);

/// What a shard does in a role.
pub(crate) trait ShardRole<F: Fs + 'static, R: ReplicationRpc + 'static>:
    Sized + Into<ShardState<F, R>>
{
    /// This member's copy of the shard.
    fn replica(&self) -> &Replica<F, R>;

    /// Ends the parts of the role, and gives back the files, which the next role goes on with.
    async fn stop(self) -> Files<F, R>;
}

// The tests of a shard, and what those of the other modules ask one
#[cfg(any(test, feature = "test-util"))]
#[allow(
    missing_docs,
    missing_debug_implementations,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::must_use_candidate,
    clippy::return_self_not_must_use,
    clippy::new_without_default
)]
#[cfg_attr(
    not(test),
    allow(dead_code, unused_imports, clippy::all, clippy::pedantic)
)]
#[path = "../test/shard/mod.rs"]
pub mod tests;
