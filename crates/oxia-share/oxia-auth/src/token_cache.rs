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

//! The tokens that passed the verification, as Go's `token_cache.go`, so that
//! the calls that carry the same token skip the check of its signature. It is
//! keyed by the token itself: a digest would cost more than the rest of the
//! lookup.

use std::cell::RefCell;
use std::collections::HashMap;
use std::time::{Duration, SystemTime};

#[cfg(test)]
#[path = "test/token_cache.rs"]
mod tests;

/// How long a verified token is taken without being verified again, even when
/// it expires later: Go's `tokenCacheMaxTTL`.
const TOKEN_CACHE_MAX_TTL: Duration = Duration::from_secs(60);

/// The most tokens that the cache holds: Go's `tokenCacheMaxEntries`.
const TOKEN_CACHE_MAX_ENTRIES: usize = 10_000;

#[derive(Debug, Clone)]
struct TokenCacheEntry {
    user_name: String,
    expiry: SystemTime,
}

/// The cache of a core's provider, which only its core reads and writes.
///
/// It holds at most 10,000 tokens, and forgets all of them when a new one
/// would go past that bound.
#[derive(Debug, Clone, Default)]
pub(crate) struct TokenCache {
    entries: RefCell<HashMap<String, TokenCacheEntry>>,
}

impl TokenCache {
    /// The user name of `token`, if it was verified and is still taken at
    /// `now`.
    pub(crate) fn get(&self, token: &str, now: SystemTime) -> Option<String> {
        let entries = self.entries.borrow();
        let entry = entries.get(token)?;
        (now < entry.expiry).then(|| entry.user_name.clone())
    }

    /// Takes `token` as verified for `user_name` until `expiry`, or for at
    /// most a minute from `now`, so that a revoked key stops being trusted
    /// soon.
    pub(crate) fn put(&self, token: &str, user_name: &str, expiry: SystemTime, now: SystemTime) {
        let expiry = expiry.min(now + TOKEN_CACHE_MAX_TTL);
        let mut entries = self.entries.borrow_mut();
        if entries.len() >= TOKEN_CACHE_MAX_ENTRIES {
            entries.clear();
        }
        let entry = TokenCacheEntry {
            user_name: user_name.to_owned(),
            expiry,
        };
        entries.insert(token.to_owned(), entry);
    }
}
