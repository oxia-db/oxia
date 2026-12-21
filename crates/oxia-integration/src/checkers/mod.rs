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

//! The checkers of the scenarios: pure functions of a recorded [`History`],
//! with no network, runtime or simulation, so a history from the simulated
//! cluster, from a real one, or written by hand in a test is checked the same
//! way.
//!
//! # The history
//!
//! The harness records every call of a client as one [`Operation`]: its
//! request, when it was invoked and completed, the client, the shard, and its
//! [`Outcome`], which is one of three, as in the `History` of the gRPC faults
//! (#2215), there for puts and here for every kind of call:
//!
//! - **`Acked`**: the server answered with success. The call took effect at
//!   one point between its invoke and its completion.
//! - **`Refused`**: the server answered with a status that says it didn't
//!   apply the call (`UnexpectedVersionId`, `KeyNotFound`,
//!   `SessionDoesNotExist`, ...). It never takes effect.
//! - **`Unknown`**: the call failed, or the client never learned its outcome
//!   (a lost response, a reset stream, a timeout, a client that died). It took
//!   effect at one point after its invoke and before the history's
//!   [`quiesced`](History::quiesced) time, or never: **even after a later
//!   call of the same client**, such as its own retry. Nothing in the server
//!   orders a failed attempt before its retry, so unlike the Java checkers of
//!   oxia-db/chaos, these don't assume it.
//!
//! The harness never retries a call to success: each attempt is an operation
//! of its own, and writes a value of its own, so a read tells which attempt it
//! sees. Besides the calls, a history holds the [`Subscription`]s of the
//! clients and what they delivered ([`NotificationBatch`]es and
//! [`SequenceUpdate`]s, in the order each subscription delivered them), the
//! [`ClusterEvent`]s (leader changes, the windows when a shard could not
//! commit, the clients that died), and the [`Bounds`] the harness guarantees
//! on its network and commits, which each scenario states: there is no
//! default.
//!
//! Proposed extensions of #2215's `History`: an `Unknown` outcome for every
//! kind of call; the invoke and completion times, the client and the shard of
//! each call; the streams and the cluster events; and `quiesced`, by when an
//! unknown effect has happened. The per-shard order of a list, which needs the
//! client to record each shard's page apart from its merge, is left for
//! later.
//!
//! # The checkers
//!
//! Each returns the [`Violation`]s it finds, empty when the history is
//! correct. They share one rule: a violation is something that **no** order
//! of the effects explains, where each acknowledged call takes effect within
//! its window and each unknown one within its window or never (see
//! [`timeline`]). So they never fail a history that Oxia could produce, and
//! each one's docs say what it cannot detect. Go's server is the reference
//! for every rule.
//!
//! - [`key_order`]: Oxia's order of keys, in which lists and ranges are
//!   checked.
//! - [`kv`]: records, puts, deletes and gets of single keys.
//! - [`notifications`]: what the notification streams deliver.
//! - [`sessions`]: ephemeral records, their sessions and their expiry.
//! - [`versioning`]: conditional puts and deletes.
//! - [`ranges`]: lists, range scans, and the gets by floor, ceiling, lower and
//!   higher.
//! - [`sequences`]: the keys a sequence assigns, and its update streams.
//! - [`secondary_index`]: gets, lists and scans by a secondary index.

pub mod history;
pub mod key_order;
pub mod kv;
// pub mod notifications;
// pub mod ranges;
// pub mod secondary_index;
// pub mod sequences;
// pub mod sessions;
pub mod timeline;
// pub mod versioning;
mod violation;

#[cfg(test)]
mod tests;

pub use history::{
    Bounds, ClusterEvent, History, NotificationBatch, Operation, Outcome, SequenceUpdate,
    Subscription,
};
pub use violation::{Checker, Violation};
