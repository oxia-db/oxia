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

//! The versions of TLS of the `--tls-min-version` and `--tls-max-version`
//! flags.

use std::num::ParseIntError;

/// Parses a version of TLS, such as `0x0303`, or 771, for TLS 1.2: Go's flags
/// take a number in hexadecimal too.
pub(crate) fn parse_tls_version(value: &str) -> Result<u16, ParseIntError> {
    match value.strip_prefix("0x").or(value.strip_prefix("0X")) {
        Some(digits) => u16::from_str_radix(digits, 16),
        None => value.parse(),
    }
}

#[cfg(test)]
#[path = "../test/common/tls_version.rs"]
mod tests;
