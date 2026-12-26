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

//! The database itself, as Go's `db.go`: the entries of the log that it applies, the internal keys
//! that follow their records, the reads of the clients and their iterators, the records that it
//! keeps for itself, its features and its term, and its checkpoints.

pub(crate) mod checkpoint;
mod cursors;
mod db;
pub mod feature;
mod internal_keys;
mod iter;
mod operations;
mod process;
mod read;
mod records;
pub(crate) mod term;
mod write;

pub use self::cursors::{Gets, Keys, Records};
pub(super) use self::db::{
    CHECKSUM_KEY, COMMIT_OFFSET_KEY, FEATURE_FLAG_PREFIX, LAST_VERSION_ID_KEY, Scratch,
};
pub use self::db::{Db, INVALID_OFFSET, Stats};
pub(crate) use self::iter::PrefixIter;
pub(super) use self::records::{
    decode_entry, push_hex16, put_internal, put_number, read_number, set_found, set_not_found,
};
pub use self::write::{Rejection, Written};

use self::iter::{ListIter, RangeScanIter};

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
#[path = "../test/db/mod.rs"]
pub mod tests;
