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

//! A shard's write-ahead log, as `oxiad/dataserver/wal` is in Go
//! (`docs/rust/2-architecture.md` §4), on [fanwal].
//!
//! [`Wal`] is the log, a [`Reader`] reads its entries in order, and a
//! [`Factory`] opens the log of each shard with its trimming. fanwal writes
//! and reads the segments in its V1 format, which is the Go log's
//! (`.txnx`/`.idxx`) byte for byte, so a directory moves between the Go log
//! and this one, both ways. This crate keeps the Go log's API, offsets and
//! metrics on top of it.

mod entry_crc;
mod error;
mod factory;
mod log;
mod metrics;
mod options;
mod reader;
mod trimmer;
mod wal;

pub use self::wal::INVALID_OFFSET;
pub use entry_crc::EntryCrc;
pub use error::WalError;
pub use factory::{DEFAULT_MEMORY_LIMIT, Factory, FactoryOptions};
pub use log::Wal;
pub use options::Options;
pub use reader::{Reader, Record};
pub use trimmer::{CommitOffsetProvider, DEFAULT_RETENTION, TrimmerOptions};

#[cfg(test)]
#[path = "test/lib.rs"]
mod tests;
