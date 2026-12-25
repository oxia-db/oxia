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

//! The ends of the replication of a shard on this member: the [`Local`], which
//! applies the committed entries to its state machine, on every member; the
//! [`Upstream`] of a follower, which takes the entries of its leader; and a
//! [`Downstream`] of a leader for each other member, which sends it the entries.
//!
//! Each one runs in tasks of its own, from its `new` to its `close`.

mod downstream;
mod local;
mod replica;
mod upstream;

pub(super) use self::downstream::{Downstream, Target, split_metadata};
pub(super) use self::local::{Answer, Answers, Applying, Local};
pub(super) use self::replica::Replica;
pub(super) use self::upstream::{Heard, Stream, Upstream};
