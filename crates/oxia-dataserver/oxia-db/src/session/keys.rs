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

//! The keys of the sessions.

use crate::db::push_hex16;

/// The start of the keys of the sessions: with a '/' and the id of a session,
/// in hexadecimal, it is the key of the session.
const SESSION_KEY_PREFIX: &[u8] = b"__oxia/session";

/// Writes into `key` the key of the session `id`, which holds its metadata:
/// the prefix of the sessions, a '/' and the id, in 16 hexadecimal digits.
pub fn session_key(id: i64, key: &mut Vec<u8>) {
    key.clear();
    key.extend_from_slice(SESSION_KEY_PREFIX);
    key.push(b'/');
    push_hex16(id, key);
}

#[cfg(test)]
#[path = "../test/session/keys.rs"]
mod tests;
