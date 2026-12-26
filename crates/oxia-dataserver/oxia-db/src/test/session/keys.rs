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

/// The key of a session is the prefix of the sessions, a '/' and the id in 16
/// hexadecimal digits, with a sign if it is negative, as Go's `%016x` formats
/// it.
#[test]
fn test_session_key() {
    let mut key = Vec::new();
    session_key(0xc0de, &mut key);
    assert_eq!(key, b"__oxia/session/000000000000c0de");
    session_key(-1, &mut key);
    assert_eq!(key, b"__oxia/session/-000000000000001");
}
