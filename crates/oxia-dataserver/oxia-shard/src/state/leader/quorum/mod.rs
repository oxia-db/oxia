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

//! What a leader proposes to the members of its shard, and when a majority of them holds it:
//!
//! - it takes the [`Proposal`]s, and appends the entry of each at the next offset. The
//!   [`Promise`](crate::Promise) of each tells what the entry did, once it is applied;
//! - it commits an entry once a [majority](majority()) of the members holds it.

mod majority;
mod promise;
mod proposal;

pub(crate) use self::promise::Committed;
pub use self::promise::Promise;
pub(crate) use self::proposal::{Proposal, ProposalWriter};
