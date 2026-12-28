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

//! The secondary indexes, from `secondary_indexes.go`. Each index of a record
//! gives it an entry: an empty record, whose key holds the name of the index,
//! the secondary key and the key of the record. The writes keep the entries in
//! step with the records.
//!
//! A list or a range scan through an index reads the entries of the index in
//! the range of its secondary keys, and a range scan reads the record of each
//! entry, at the same point in time as the entries. A get through an index
//! finds an entry by its secondary key, and reads its record at the same point
//! in time too.
//!
//! The reads of a split child that holds records outside its hash range skip
//! their entries (`PrefixIter::keep_index_entries`).

mod find_entry;
mod get;
pub(crate) mod keys;
mod list;
mod range_scan;
mod write;

pub(crate) use self::get::{IndexGetBuf, secondary_index_get};
pub(crate) use self::list::{IndexListIter, secondary_index_list};
pub(crate) use self::range_scan::{IndexRangeScanIter, secondary_index_range_scan};
pub(crate) use self::write::{
    EntriesUpdate, delete_entries, has_valid_names, update_entries, write_entries,
};

// Its tests, whose helpers the tests of other crates use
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
#[path = "../test/sec_indexes/mod.rs"]
pub mod tests;
