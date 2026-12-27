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

//! What a [`Shard`](crate::Shard) serves: the traits of its callers, a file for each.
//!
//! A call that changes the shard [opens](crate::Shard::ensure_open) its files, if they aren't open, and
//! ends what others wait for another server for, if the shard needs it more. It then waits for its
//! [turn](crate::Shard::turn), and takes the shard from its [state](crate::Shard::with_state) to the next. A
//! direct one doesn't wait: it takes what the shard [shows](crate::shard::View), and goes on with that while
//! the shard changes.

mod control;
mod reader;
mod replication;
