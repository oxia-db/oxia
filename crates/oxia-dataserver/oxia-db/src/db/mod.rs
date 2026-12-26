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

//! The database itself, as Go's `db.go`: what a write does besides its records,
//! the writes and the reads it applies, the iterators of its reads, the records
//! it keeps for itself, its features and its term, and its checkpoints.

mod callback;
pub(crate) mod checkpoint;
mod db;
pub mod feature;
mod iter;
mod operations;
mod process;
mod read;
mod records;
pub(crate) mod term;

pub use self::callback::{NoOpCallback, UpdateCallback};
pub(super) use self::db::{
    CHECKSUM_KEY, COMMIT_OFFSET_KEY, FEATURE_FLAG_PREFIX, LAST_VERSION_ID_KEY, Scratch,
};
pub use self::db::{DELETE_RANGE_THRESHOLD, Db, INVALID_OFFSET, Stats};
pub use self::iter::{ListIter, ListPrefixIter, PrefixIter, RangeScanIter};
pub use self::records::{decode_entry, decode_record, push_hex16, set_not_found};
pub(super) use self::records::{put_internal, put_number, read_number, set_found};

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
