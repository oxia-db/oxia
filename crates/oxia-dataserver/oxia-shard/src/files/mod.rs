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

//! What a shard has on this member, the [`Files`], which go from one role of the shard to the next:
//! its [log](crate::log), and its [replica](crate::replica), whose database the log is applied to.
//! What is about both is here: how they open, convert, truncate, close and go, and how a snapshot
//! takes their place.

mod files;

pub(crate) use self::files::Files;

// The files that the tests of a shard's parts run on
#[cfg(test)]
pub(crate) use self::files::tests;
