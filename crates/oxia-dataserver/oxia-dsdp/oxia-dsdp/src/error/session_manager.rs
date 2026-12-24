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

//! Why a call to the session manager fails.

use oxia_error::ProtocolError;

/// Why a call to the session manager fails.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum SessionError {
    /// The timeout of a new session is out of bounds, as Go's
    /// `ErrInvalidSessionTimeout`: `INVALID_ARGUMENT`.
    #[error("timeoutMs={timeout_ms}: {}", ProtocolError::InvalidSessionTimeout)]
    InvalidSessionTimeout {
        /// The timeout that the client asked for, in milliseconds.
        timeout_ms: u32,
    },
    /// No live session has the id, as Go's `ErrSessionNotFound`: `NOT_FOUND`.
    #[error("{}", ProtocolError::SessionNotFound)]
    SessionNotFound,
    /// The manager is stopped, by a new term or the close of the shard, as
    /// Go's `ErrNodeIsNotLeader`: `ABORTED`, which the clients retry on the
    /// leader of the shard.
    #[error("{}", ProtocolError::NodeIsNotLeader)]
    NodeIsNotLeader,
}

/// The status of the error, as Go's `IntoGrpcStatusError` gives it: the code
/// and the reason of its protocol error, with its own text.
impl From<SessionError> for oxia_error::Status {
    fn from(error: SessionError) -> Self {
        let protocol = match error {
            SessionError::InvalidSessionTimeout { .. } => ProtocolError::InvalidSessionTimeout,
            SessionError::SessionNotFound => ProtocolError::SessionNotFound,
            SessionError::NodeIsNotLeader => ProtocolError::NodeIsNotLeader,
        };
        protocol.status(error.to_string(), None)
    }
}

#[cfg(test)]
#[path = "../test/error/session_manager.rs"]
mod tests;
