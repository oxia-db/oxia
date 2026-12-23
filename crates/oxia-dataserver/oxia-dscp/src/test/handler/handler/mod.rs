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

//! The handlers of the internal port on a shard, by behavior: those of the
//! coordinator, and those of the leaders, whose follower they change too.
//! `DeleteShard` has the shard leave its slot: its tests are in the data
//! server, on real slots.

mod calls;
mod fixtures;
mod followers;
mod replication;
mod shards;
mod status;
mod terms;
