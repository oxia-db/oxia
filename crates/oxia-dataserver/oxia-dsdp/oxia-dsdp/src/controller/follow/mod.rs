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

//! The follower of a shard, as `oxiad/dataserver/controller/follow` is in Go:
//! [`follower_controller::FollowerController`], which appends what the leader
//! replicates, takes the terms that the coordinator gives it and truncates its
//! log to the head of the leader, and the buffer of the entries that it appended
//! and hasn't applied yet, [`appended_entries::AppendedEntries`].

pub mod appended_entries;
pub mod follower_controller;
mod follower_wal;
mod log_synchronizer;
