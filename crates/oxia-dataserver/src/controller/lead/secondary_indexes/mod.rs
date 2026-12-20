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

//! What the writes do to the secondary indexes, from `secondary_indexes.go`,
//! and the callback of the writes, which keeps the sessions and the indexes in
//! step with the records. Each secondary index of a record gives it an entry:
//! an empty record, whose key holds the name of the index, the secondary key
//! and the key of the record.
//!
//! A list or a range scan through an index reads the entries of the index in
//! the range of its secondary keys, and a range scan reads the record of each
//! entry, at the same point in time as the entries. A get through an index
//! finds an entry by its secondary key, and reads its record at the same point
//! in time too.
//!
//! The reads of a split child that holds records outside its hash range skip
//! their entries (`kept_index_entries`).

mod find_entry;
mod get;
mod keys;
mod list;
mod range_scan;
mod write;

pub use self::get::{IndexGetBuf, secondary_index_get};
pub(crate) use self::keys::{index_key, parse_secondary_index_key};
pub use self::list::{IndexListIter, secondary_index_list};
pub use self::range_scan::{IndexRangeScanIter, secondary_index_range_scan};
pub use self::write::WrapperUpdateCallback;
pub(crate) use self::write::delete_entries;

#[cfg(test)]
pub(crate) mod tests;
