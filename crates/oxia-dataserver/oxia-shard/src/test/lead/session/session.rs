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

/// The timeout of a new session is from 2 s to 5 min, as Go's `createSession`
/// checks it.
#[test]
fn test_validate_session_timeout() {
    for timeout_ms in [2_000, 300_000] {
        validate_session_timeout(timeout_ms).unwrap();
    }
    for timeout_ms in [0, 1_999, 300_001, 3_600_000] {
        let err = validate_session_timeout(timeout_ms).unwrap_err();
        assert_eq!(
            err.to_string(),
            format!("timeoutMs={timeout_ms}: oxia: invalid session timeout")
        );
    }
}
