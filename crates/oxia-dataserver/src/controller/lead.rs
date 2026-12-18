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

//! The leader of a shard, as `oxiad/dataserver/controller/lead` is in Go: here
//! only the callback of the writes, [`WrapperUpdateCallback`], which keeps the
//! shadow keys of the sessions and the entries of the secondary indexes in
//! step with the records, and the reads through the indexes:
//! [`secondary_index_list`], [`secondary_index_range_scan`] and
//! [`secondary_index_get`]. The followers apply the writes with the callback
//! too. And the tracker of the offsets that the leader synced and that its
//! followers acknowledged, [`quorum_ack_tracker::QuorumAckTracker`]. And the
//! sessions of a term, [`session_manager::SessionManager`], without its
//! writes. And the leader controller,
//! [`leader_controller::LeaderController`], which opens the shard and leads
//! it with no followers. And the cursors of the followers on the leader's log,
//! [`follower_cursor::FollowerCursor`].

mod bitset;
pub mod follower_cursor;
pub mod leader_controller;
pub mod quorum_ack_tracker;
mod secondary_indexes;
pub mod session;
pub mod session_manager;

pub(crate) use self::secondary_indexes::delete_entries;
pub use self::secondary_indexes::{
    IndexGetBuf, IndexListIter, IndexRangeScanIter, WrapperUpdateCallback, secondary_index_get,
    secondary_index_list, secondary_index_range_scan,
};
pub(crate) use self::secondary_indexes::{index_key, parse_secondary_index_key};

#[cfg(test)]
mod tests;
