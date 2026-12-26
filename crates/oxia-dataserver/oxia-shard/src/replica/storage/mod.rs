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

//! What this member holds of a shard, its [`Storage`]: the log and the database, and the
//! [`Offsets`] up to which the log is committed, and applied to the database.
//!
//! The log is a [`fanwal::Log`] in the format of the Go WAL ([`fanwal::Format::V1`]), so that
//! the files stay byte for byte those of Go, and every shard can go back to the Go server. It
//! trims up to the applied offset by itself, and never drops an entry up to the committed one.

mod log;
mod offsets;
mod storage;

pub use self::log::{DEFAULT_SEGMENT_SIZE, WalOptions};
pub(crate) use self::log::{FlushDatabase, delete_log};
pub(crate) use self::offsets::{Offsets, to_offset};
pub(crate) use self::storage::Storage;

// The fixtures of the logs, which the tests of other modules use
#[cfg(any(test, feature = "test-util"))]
pub use self::log::tests;
// The storages that the tests of a shard's parts run on
#[cfg(test)]
pub(crate) use self::storage::tests::{entry_id, open_in, open_storage};
