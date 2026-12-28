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

//! What the coordinator that leads runs, as `oxiad/coordinator/runtime` is in Go, with the rounds of its
//! `scheduler`.

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "what uses it comes in the next patches")
)]
mod assignments;

#[cfg(test)]
#[path = "../test/cluster/mod.rs"]
mod tests;
