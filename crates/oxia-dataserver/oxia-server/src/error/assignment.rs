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

//! Why the dispatcher refuses the stream of a client.

use oxia_error::ProtocolError;
use oxia_error::{Code, Status};

use oxia_rpc::error::AuthorityError;

/// Why the dispatcher refuses the stream of a client.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub(crate) enum AssignmentError {
    /// The assignments haven't arrived yet, as Go's `ErrNotInitialized`:
    /// `UNAVAILABLE`, which the clients retry.
    #[error("{}", ProtocolError::NotInitialized)]
    NotInitialized,
    /// The assignments have no such namespace, as Go's
    /// `ErrNamespaceNotFound`: `NOT_FOUND`.
    #[error("{}", ProtocolError::NamespaceNotFound)]
    NamespaceNotFound,
    /// A standalone server can't tell the authority that the client connected
    /// to, which its assignments name as the leader: `INTERNAL` if the request
    /// has none, else `INVALID_ARGUMENT`, as in Go.
    #[error("{}", authority_message(.0))]
    Authority(AuthorityError),
}

fn authority_message(error: &AuthorityError) -> String {
    match error {
        AuthorityError::NotIdentified => "oxia: authority not identified".to_owned(),
        error => format!("oxia: invalid authority address: {error}"),
    }
}

/// The status of the error, as Go gives it: the code and the reason of its
/// protocol error, or a status of its own, with no reason, for the authority.
impl From<AssignmentError> for Status {
    fn from(error: AssignmentError) -> Self {
        let message = error.to_string();
        match error {
            AssignmentError::NotInitialized => ProtocolError::NotInitialized.status(message, None),
            AssignmentError::NamespaceNotFound => {
                ProtocolError::NamespaceNotFound.status(message, None)
            }
            AssignmentError::Authority(AuthorityError::NotIdentified) => {
                Status::new(Code::Internal, message)
            }
            AssignmentError::Authority(AuthorityError::Invalid { .. }) => {
                Status::new(Code::InvalidArgument, message)
            }
        }
    }
}

#[cfg(test)]
#[path = "../test/error/assignment.rs"]
mod tests;
