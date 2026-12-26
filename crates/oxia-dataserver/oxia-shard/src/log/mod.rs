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

//! The log of a shard: a [`ShardLog`] is a handle on it. Whoever writes to the log has one, the
//! quorum of a leader or the upstream of a follower, and so has whoever reads it: the
//! [replica](crate::replica), which applies its entries, and the streams to the other members.
//!
//! It is a [`fanwal::Log`] in the format of the Go WAL ([`fanwal::Format::V1`]), so that the files
//! stay byte for byte those of Go, and every shard can go back to the Go server. It trims up to the
//! applied offset by itself, and never drops an entry up to the committed one, which it reads in
//! its [`Offsets`].

mod hooks;
mod log;
mod offsets;

pub(crate) use self::hooks::ShardHooks;
pub(crate) use self::log::ShardLog;
pub(crate) use self::offsets::{Offsets, to_offset};

// The fixtures of the logs, which the tests of other modules use
#[cfg(any(test, feature = "test-util"))]
pub use self::log::tests;
