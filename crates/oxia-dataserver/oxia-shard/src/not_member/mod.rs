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

//! A shard without a term, [`NotMember`]: a leader called this member before the coordinator did, or
//! the member lost its files. It takes a new term, which fences it, or the snapshot of a leader,
//! which it then follows, and refuses the other calls.

mod not_member;

pub(crate) use self::not_member::NotMember;
