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

use oxia_error::ProtocolError;

use super::*;

/// The status of an error has the code and the reason of its protocol error,
/// and the error's own text.
#[test]
fn test_error_status() {
    for (error, protocol) in [
        (
            SessionError::InvalidSessionTimeout { timeout_ms: 1 },
            ProtocolError::InvalidSessionTimeout,
        ),
        (
            SessionError::SessionNotFound,
            ProtocolError::SessionNotFound,
        ),
        (
            SessionError::NodeIsNotLeader,
            ProtocolError::NodeIsNotLeader,
        ),
    ] {
        let status = oxia_error::Status::from(error);
        assert_eq!(
            format!("{status:?}"),
            format!("{:?}", protocol.status(error.to_string(), None)),
            "{error}"
        );
        assert_eq!(ProtocolError::from_status(&status), Some(protocol));
    }
}
