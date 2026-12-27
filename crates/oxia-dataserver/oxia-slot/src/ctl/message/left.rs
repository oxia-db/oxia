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

//! The end of a shard on its slot.

/// `shard` was deleted on its slot, which keeps it: it counts no more in the
/// load of the slot, until a call makes it again.
#[derive(Debug)]
pub struct Left {
    /// The shard.
    pub(crate) shard: i64,
}
