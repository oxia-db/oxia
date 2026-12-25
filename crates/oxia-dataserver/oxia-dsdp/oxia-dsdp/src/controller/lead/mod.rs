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

//! What a leader does for its clients beside the writes and the reads themselves, as
//! `oxiad/dataserver/controller/lead` is in Go: the callback of the writes,
//! [`WrapperUpdateCallback`], which keeps the shadow keys of the sessions and the
//! entries of the secondary indexes in step with the records, and which the followers
//! apply the writes with too; the reads through the indexes, [`secondary_index_list`],
//! [`secondary_index_range_scan`] and [`secondary_index_get`]; and the sessions of a
//! term, [`session_manager::SessionManager`]. The leader itself is in
//! [`shard`](crate::shard).

pub(crate) mod secondary_indexes;
pub mod session;
pub mod session_manager;

pub use self::secondary_indexes::{
    IndexGetBuf, WrapperUpdateCallback, secondary_index_get, secondary_index_list,
    secondary_index_range_scan,
};

#[cfg(test)]
#[path = "../../test/controller/lead.rs"]
mod tests;
