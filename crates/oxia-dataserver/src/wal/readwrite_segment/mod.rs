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

//! The segment that the log appends to, as `readwrite_segment.go` is in Go,
//! without mapping its file (`docs/rust/4-compatibility.md` §2.2).

mod close;
mod flush;
mod readwrite_segment;
mod recovery;
mod truncate;

pub use readwrite_segment::ReadWriteSegment;

#[cfg(test)]
mod tests;
