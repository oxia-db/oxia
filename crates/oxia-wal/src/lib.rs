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
//! (`docs/rust/2-architecture.md` §4).
//!
//! [`Wal`] is the log, a [`Reader`] reads its entries in order, and a [`Trimmer`]
//! removes the old ones. It has the
//! format of the files, [`codec`], and the
//! segments, which hold the entries of the log in those files:
//! [`ReadWriteSegment`], the one that the log appends to, and
//! [`ReadOnlySegment`], one that it no longer appends to. They read and write their files through roble's [`Fs`], where
//! the Go segments map them in memory.
//!
//! [`Fs`]: roble::Fs

pub mod codec;
mod error;
mod factory;
mod file_io;
mod log;
mod options;
mod reader;
mod readonly_segment;
mod readonly_segments;
mod readwrite_segment;
mod recent_entries;
mod segment_config;
mod trimmer;

pub use error::WalError;
pub use factory::{Factory, FactoryOptions};
pub use log::{CommitOffset, Wal};
pub use options::Options;
pub use reader::{READ_NEXT, Reader};
pub use readonly_segment::ReadOnlySegment;
pub use readwrite_segment::ReadWriteSegment;
pub use trimmer::{
    CommitOffsetProvider, DEFAULT_CHECK_INTERVAL, DEFAULT_RETENTION, Trimmer, TrimmerOptions,
};

/// The offset before the first entry of a log, which the last offset of a log
/// with no entry is, as `InvalidOffset` in Go.
pub const INVALID_OFFSET: i64 = -1;
