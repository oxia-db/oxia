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

use super::*;

/// What the callers tell apart is in the code of the status, or in its details.
#[test]
fn test_error_from_status() {
    let of = |status: Status| CoordinatorError::from(status);
    assert!(matches!(
        of(ProtocolError::InvalidTerm.into()),
        CoordinatorError::CallRefused(ProtocolError::InvalidTerm)
    ));
    // Its status is `Unavailable`, but the server is there
    assert!(matches!(
        of(ProtocolError::NotInitialized.into()),
        CoordinatorError::CallRefused(ProtocolError::NotInitialized)
    ));
    assert!(matches!(
        of(Status::deadline_exceeded("")),
        CoordinatorError::DeadlineExceeded
    ));
    assert!(matches!(
        of(Status::cancelled("")),
        CoordinatorError::CallCancelled
    ));
    assert!(matches!(
        of(Status::unavailable("")),
        CoordinatorError::DataServerUnavailable(_)
    ));
    assert!(matches!(
        of(Status::unimplemented("")),
        CoordinatorError::CallFailed(_)
    ));
}

#[test]
fn test_error_display() {
    let error = CoordinatorError::from(Status::unavailable("connection refused"));
    assert_eq!(
        error.to_string(),
        "the data server is unavailable: connection refused"
    );
    let error = CoordinatorError::from(ProtocolError::InvalidTerm);
    assert_eq!(error.to_string(), "oxia: invalid term");
}

/// The election of a shard says why each member wasn't fenced.
#[test]
fn test_error_quorum_missing() {
    let unavailable = CoordinatorError::from(Status::unavailable("connection refused"));
    let refused = CoordinatorError::from(ProtocolError::NotInitialized);
    assert!(!unavailable.is_not_initialized());
    let error = CoordinatorError::QuorumMissing(vec![unavailable, refused]);
    assert_eq!(
        error.to_string(),
        "the election didn't fence a quorum of the members: the data server is unavailable: \
         connection refused; oxia: server not initialized yet"
    );
    assert!(error.is_not_initialized());
}
