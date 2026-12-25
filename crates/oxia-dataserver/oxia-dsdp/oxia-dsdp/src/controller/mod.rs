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

//! What the shards of the data plane are served with, from
//! `oxiad/dataserver/controller`: the shards of a core ([`shard_director`]), what a
//! leader does for its clients ([`lead`]), and the arguments and the results of the calls
//! that move a shard from one role to the next ([`term`]). The roles are in
//! [`shard`](crate::shard).

pub mod lead;
pub mod shard_director;
pub mod term;
