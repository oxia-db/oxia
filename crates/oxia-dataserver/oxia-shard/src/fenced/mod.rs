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

//! A shard between two leaders. A new term fences it, whatever it did in the one before, and it
//! stays so until it leads the term, or follows its leader.

mod fenced;

pub use self::fenced::FencedHead;
pub(crate) use self::fenced::{Fenced, check_new_term, fence, truncate_log};
