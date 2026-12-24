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

//! Why a duration couldn't be parsed.

use std::fmt::Write;

/// Why a duration couldn't be parsed, with the messages of Go's
/// `time.ParseDuration`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ParseDurationError {
    /// It isn't a duration, or one that an `i64` of nanoseconds holds.
    #[error("invalid duration {}", quote(.0))]
    Invalid(String),
    /// A number has no unit.
    #[error("missing unit in duration {}", quote(.0))]
    MissingUnit(String),
    /// A unit isn't one of those of durations.
    #[error("unknown unit {} in duration {}", quote(.unit), quote(.input))]
    UnknownUnit {
        /// The unit.
        unit: String,
        /// The duration.
        input: String,
    },
}

/// Quotes `s` as Go's `time` package quotes it in its errors: with the bytes
/// of what isn't printable ASCII as `\x` escapes.
fn quote(s: &str) -> String {
    let mut quoted = String::from('"');
    for c in s.chars() {
        if c.is_ascii() && c >= ' ' {
            if c == '"' || c == '\\' {
                quoted.push('\\');
            }
            quoted.push(c);
        } else {
            for byte in c.encode_utf8(&mut [0; 4]).bytes() {
                // Writing to a String can't fail
                let _ = write!(quoted, "\\x{byte:02x}");
            }
        }
    }
    quoted.push('"');
    quoted
}
