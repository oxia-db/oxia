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

//! Why the authority of a request is refused.

/// Why the authority of a request is refused.
///
/// The messages are Go's, but for the quoting of the address: Go's `%q` and
/// Rust's `{:?}` quote a printable address alike, and escape the others each
/// their own way.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AuthorityError {
    /// The request has no `:authority`.
    #[error("authority not identified")]
    NotIdentified,
    /// The authority is not a `host:port` pair.
    #[error("{}", .problem.message(.address))]
    Invalid {
        /// The authority.
        address: String,
        /// What is wrong with it.
        problem: Problem,
    },
}

/// What is wrong with the address of an authority.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Problem {
    /// It starts with a scheme, as `https://`.
    Scheme,
    /// It has a path.
    Path,
    /// It has a query.
    Query,
    /// It has a fragment.
    Fragment,
    /// Go's `net.SplitHostPort` refuses it, for this reason.
    NotHostPort(&'static str),
    /// Its host is empty.
    EmptyHost,
}

impl Problem {
    fn message(self, address: &str) -> String {
        let what = match self {
            Problem::Scheme => "must not contain a scheme",
            Problem::Path => "must not contain a path",
            Problem::Query => "must not contain a query string",
            Problem::Fragment => "must not contain a fragment",
            // As Go's `net.AddrError`, which names the address unless empty
            Problem::NotHostPort(reason) if address.is_empty() => {
                return format!(
                    "authority address {address:?} is not a valid host:port pair: {reason}"
                );
            }
            Problem::NotHostPort(reason) => {
                return format!(
                    "authority address {address:?} is not a valid host:port pair: address {address}: {reason}"
                );
            }
            Problem::EmptyHost => "has an empty host",
        };
        format!("authority address {address:?} {what}")
    }
}
