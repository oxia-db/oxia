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

//! The id of a new cluster.

#[cfg(test)]
#[path = "../test/metadata/instance_id.rs"]
mod tests;

/// A random UUID, as Go's `uuid.NewString`.
///
/// # Panics
///
/// The system has no random numbers: two clusters must not have the same id.
pub(super) fn new_instance_id() -> String {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).expect("the system gives random numbers");
    // Version 4, of variant 1
    let bits = u128::from_be_bytes(bytes);
    let bits = bits & !(0xf << 76) & !(0b11 << 62) | 0x4 << 76 | 0b10 << 62;
    let hex = format!("{bits:032x}");
    let (time_low, time_mid, time_high) = (&hex[..8], &hex[8..12], &hex[12..16]);
    format!(
        "{time_low}-{time_mid}-{time_high}-{}-{}",
        &hex[16..20],
        &hex[20..]
    )
}
