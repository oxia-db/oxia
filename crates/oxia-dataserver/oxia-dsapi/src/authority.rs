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

//! The authority of a request, from `authority.go`: the address, a
//! `host:port` pair, that the client sent its request to, which the request
//! carries as its `:authority`.

use oxia_error::{ProtocolError, Status};

use crate::assignment::ShardAssignmentsDispatcher;

/// Checks the `authority` that a call to the public port was sent to, as Go's
/// `validateAuthority`: it must be one that the `assignments` allow, and every
/// call is refused until they come.
///
/// # Errors
///
/// `NotInitialized` before the assignments come; `InvalidArgument` when the
/// call names no authority, or one that isn't a `host:port` pair; and
/// `PermissionDenied` when the assignments don't allow it.
pub fn check(
    assignments: &ShardAssignmentsDispatcher,
    authority: Option<&str>,
) -> Result<(), Status> {
    if !assignments.initialized() {
        return Err(ProtocolError::NotInitialized.into());
    }
    let authority = from_header(authority)
        .map_err(|error| Status::invalid_argument(format!("oxia: invalid authority: {error}")))?;
    if !assignments.has_authority(authority) {
        let message = format!("oxia: unexpected authority {authority:?}");
        return Err(Status::permission_denied(message));
    }
    Ok(())
}

/// The authority of a request whose `:authority` is `header`, as Go's
/// `GetAuthority`, which reads it from the metadata of the request: here the
/// transport reads it.
pub fn from_header(header: Option<&str>) -> Result<&str, AuthorityError> {
    let authority = header.ok_or(AuthorityError::NotIdentified)?;
    validate_authority_address(authority)?;
    Ok(authority)
}

/// `authority` without the scheme it starts with, if any, as Go's
/// `StripAuthorityScheme`.
#[must_use]
pub fn strip_authority_scheme(authority: &str) -> &str {
    authority
        .split_once("://")
        .map_or(authority, |(_, address)| address)
}

/// Checks that `address` is a `host:port` pair and nothing more, as Go's
/// `ValidateAuthorityAddress`: a scheme, a path, a query or a fragment would
/// be one that a client sends an address with.
pub fn validate_authority_address(address: &str) -> Result<(), AuthorityError> {
    let problem = if address.contains("://") {
        Problem::Scheme
    } else if address.contains('/') {
        Problem::Path
    } else if address.contains('?') {
        Problem::Query
    } else if address.contains('#') {
        Problem::Fragment
    } else {
        match split_host(address) {
            Ok("") => Problem::EmptyHost,
            Ok(_) => return Ok(()),
            Err(reason) => Problem::NotHostPort(reason),
        }
    };
    Err(AuthorityError::Invalid {
        address: address.to_owned(),
        problem,
    })
}

/// The host of `address`, split from its port as Go's `net.SplitHostPort`
/// splits it, or why that refuses it: the reasons are Go's.
fn split_host(address: &str) -> Result<&str, &'static str> {
    const MISSING_PORT: &str = "missing port in address";
    const TOO_MANY_COLONS: &str = "too many colons in address";

    // The port starts after the last colon
    let colon = address.rfind(':').ok_or(MISSING_PORT)?;
    // The host in brackets is an IPv6 address: past its brackets, the
    // address has no other bracket
    let (host, past_open, past_close) = if address.starts_with('[') {
        let close = address.find(']').ok_or("missing ']' in address")?;
        if close + 1 == address.len() {
            return Err(MISSING_PORT);
        }
        if close + 1 != colon {
            // Either the bracket isn't followed by a colon, or by one that is
            // not the last
            return Err(match address.as_bytes()[close + 1] {
                b':' => TOO_MANY_COLONS,
                _ => MISSING_PORT,
            });
        }
        (&address[1..close], 1, close + 1)
    } else {
        let host = &address[..colon];
        if host.contains(':') {
            return Err(TOO_MANY_COLONS);
        }
        (host, 0, 0)
    };
    if address[past_open..].contains('[') {
        return Err("unexpected '[' in address");
    }
    if address[past_close..].contains(']') {
        return Err("unexpected ']' in address");
    }
    Ok(host)
}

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

#[cfg(test)]
#[path = "test/authority.rs"]
mod tests;
