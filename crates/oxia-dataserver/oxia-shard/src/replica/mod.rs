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

//! The replication of a shard on this member: its own copy of the shard, the [`Replica`], which
//! applies the committed entries; the [`Upstream`] of a follower, which takes the entries of
//! its leader; and a [`Downstream`] of a leader for each other member, which sends it the
//! entries.
//!
//! Each one runs in tasks of its own, from its `new` to its `close`.

mod applying;
mod downstream;
mod replica;
mod upstream;

pub(crate) use self::applying::{Answer, Answers, Applying};
pub(crate) use self::downstream::{Downstream, Target, split_metadata};
pub(crate) use self::replica::Replica;
pub(crate) use self::upstream::{Stream, Upstream};
