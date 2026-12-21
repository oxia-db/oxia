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

//! What the notification streams deliver (chaos `notification`).
//!
//! Oxia's contract, from Go's `Notifications` (`oxiad/dataserver/database`):
//! a shard sends one batch per write batch of its log, at its offset, with
//! one notification per key: the last operation's. A put's notification
//! takes its type from the version it notifies: `KeyCreated` iff that
//! version's `modifications_count` is 0, else `KeyModified` (oxia#2203: a
//! put and its retry applied in one batch notify one `KeyModified` for a new
//! key). A delete notifies `KeyDeleted` only if it found the record; a
//! delete-range always notifies one `KeyRangeDeleted` under its start key,
//! which a later operation on that key in the same batch replaces.
//!
//! # Rules
//!
//! - Per subscription: offsets strictly increase, from the start offset it
//!   asked for. A redelivery across a resubscribe is legal, but a shard's
//!   batch at one offset is the same in every subscription.
//! - A batch names each key once.
//! - No notification of a key that no put, delete or ephemeral record named,
//!   and no range notification without a delete-range of that range, sent
//!   before the batch arrived.
//! - A put notification's type matches the `modifications_count` of its
//!   version, where an acknowledged put or a read made it known; its version
//!   is no other key's on the shard; per subscription, the versions of a key
//!   increase.
//! - Completeness, on a shard with a subscription open at the end whose
//!   first subscription began before the write: every acknowledged put is
//!   notified at its version or a later one, or by a deletion after the
//!   notifications of its earlier versions; every acknowledged delete by a
//!   notification of its key after those of the versions acknowledged before
//!   it; every acknowledged delete-range by its range notification or a later
//!   notification of its start key.
//!
//! # What it allows and misses
//!
//! An unknown write may be notified or not. The type of a version that
//! neither an acknowledgement nor a read showed isn't checked. Completeness
//! takes a subscription that resumes after a failure from the next offset (a
//! rule of the harness client); it can't tell whether a notification sits in
//! the batch of its own write, only that it comes after the earlier ones.

mod completeness;
mod notifications;

pub use notifications::check;
