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

/// A random number of the system's, which a simulation takes from its seed. std's
/// `RandomState` doesn't replay there: each hash map of the thread takes one of
/// its keys too.
pub(crate) fn random_u64() -> u64 {
    // Without one, the waits lose their jitter only
    getrandom::u64().unwrap_or_default()
}

#[cfg(test)]
#[path = "test/random.rs"]
mod tests;
