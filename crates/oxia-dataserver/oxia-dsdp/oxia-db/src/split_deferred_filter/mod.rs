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
pub(crate) use self::split_deferred_filter::{
    keeps_index_entry, read_deferred_split_filter, read_inherited_notifications,
};

// The tests of `split_deferred_filter`, whose helpers the tests of other
// modules use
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
#[path = "../test/split_deferred_filter/mod.rs"]
pub mod tests;
