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

//! A shard that leads its term, from `oxiad/dataserver/controller/lead`: its election, what
//! it does with the calls of the clients and of the coordinator, and what a split child
//! does once it leads. The [`quorum`] of the term has what a majority of its members holds.
//!
//! It also has what its clients need beside plain writes and reads: the sessions of its term,
//! [`session_manager::SessionManager`]; the reads through the secondary indexes,
//! [`secondary_index_list`], [`secondary_index_range_scan`] and [`secondary_index_get`];
//! and the callback of the writes, [`WrapperUpdateCallback`], which keeps the shadow keys of
//! the sessions and the entries of the indexes in step with the records. The followers apply
//! the writes with it too.

mod election;
mod leader;
pub(super) mod quorum;
mod secondary_indexes;
mod session;
pub(crate) mod session_manager;
mod split_filter;

pub(super) use self::leader::Leader;
pub(crate) use self::secondary_indexes::{
    IndexGetBuf, WrapperUpdateCallback, secondary_index_get, secondary_index_list,
    secondary_index_range_scan,
};

#[cfg(test)]
#[path = "../../test/shard/lead/mod.rs"]
pub(crate) mod tests;
