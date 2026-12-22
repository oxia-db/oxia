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

//! What a split child seeded with all the data of its parent does until it
//! deletes the records outside its hash range, from `split_deferred_filter.go`
//! (see [`DeferredSplitFilter`](oxia_db::DeferredSplitFilter)). None of it
//! runs on a shard that doesn't hold such records.

mod split_deferred_filter;

pub(crate) use self::split_deferred_filter::kept_index_entries;

#[cfg(test)]
#[path = "../../../test/controller/lead/split_deferred_filter/mod.rs"]
pub(crate) mod tests;
