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

//! The filter of a split child seeded with all the data of its parent, from
//! `split_deferred_filter.go`: the child deletes the records outside its hash
//! range once the split completes, through its log, in steps, and until then
//! its reads and its own writes skip them.

mod split_deferred_filter;

pub use self::split_deferred_filter::{DeferredSplitFilter, KeptRecordsIter};
pub(in crate::db) use self::split_deferred_filter::{
    keeps_index_entry, read_deferred_split_filter, read_inherited_notifications,
};

// The tests of `split_deferred_filter`, whose helpers the tests of other
// modules use
#[cfg(test)]
pub(crate) mod tests;
