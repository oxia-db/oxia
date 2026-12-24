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

//! The log of a shard: a [`fanwal::Log`] in the format of the Go WAL
//! ([`fanwal::Format::V1`]), so that the files stay byte for byte those of Go,
//! and every shard can go back to the Go server.
//!
//! A [`WalFactory`] opens the logs of a data slot, which share the slot's
//! [`fanwal::Buffer`]. A [`ShardWal`] is the log of a shard with what the
//! shard tells it: the offset that its database applied, which the log trims
//! up to by itself, and the offset that a quorum committed, below which the log
//! never drops an entry. The offsets of the shard are `i64`, with
//! [`INVALID_OFFSET`] for none, as in Go; fanwal's are `u64`.

mod factory;
mod hooks;
mod read;
mod shard_wal;

pub(crate) use self::factory::LogStart;
pub use self::factory::{DEFAULT_SEGMENT_SIZE, WalFactory, WalOptions};
pub(crate) use self::hooks::FlushDatabase;
pub use self::shard_wal::{INVALID_OFFSET, ShardWal};

// The fixtures of the logs, which the tests of other modules use
#[cfg(any(test, feature = "test-util"))]
pub use self::shard_wal::tests;
