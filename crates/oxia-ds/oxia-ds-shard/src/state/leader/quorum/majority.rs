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

//! The sizes of the quorums of an ensemble, from `oxiad/common/quorum`.
//!
//! Not ported yet: `MajorityOverlap`, which only the elections of the
//! coordinator use.

/// The number of the members of an ensemble of `n` that make a majority, as
/// Go's `Majority`: two majorities of the same ensemble always share a member.
pub(super) const fn majority(n: u32) -> u32 {
    n / 2 + 1
}

#[cfg(test)]
#[path = "../../../test/state/leader/quorum/majority.rs"]
mod tests;
