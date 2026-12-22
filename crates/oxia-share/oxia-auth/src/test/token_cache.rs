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

#[test]
fn test_token_cache() {
    let now = SystemTime::now();
    let token = "token";
    let nanosecond = Duration::from_nanos(1);

    let cache = TokenCache::default();
    assert_eq!(cache.get(token, now), None, "empty");

    let cache = TokenCache::default();
    cache.put(token, "user", now + Duration::from_secs(10), now);
    let before = now + Duration::from_secs(10) - nanosecond;
    assert_eq!(
        cache.get(token, before).as_deref(),
        Some("user"),
        "expires with the token"
    );
    assert_eq!(
        cache.get(token, now + Duration::from_secs(10)),
        None,
        "expires with the token"
    );

    let cache = TokenCache::default();
    cache.put(token, "user", now + Duration::from_secs(3600), now);
    let before = now + TOKEN_CACHE_MAX_TTL - nanosecond;
    assert_eq!(
        cache.get(token, before).as_deref(),
        Some("user"),
        "expires after the max ttl"
    );
    assert_eq!(
        cache.get(token, now + TOKEN_CACHE_MAX_TTL),
        None,
        "expires after the max ttl"
    );

    let cache = TokenCache::default();
    for i in 0..TOKEN_CACHE_MAX_ENTRIES {
        cache.put(
            &format!("token-{i}"),
            "user",
            now + Duration::from_secs(3600),
            now,
        );
    }
    assert_eq!(
        cache.entries.borrow().len(),
        TOKEN_CACHE_MAX_ENTRIES,
        "bounded"
    );
    cache.put(token, "user", now + Duration::from_secs(3600), now);
    assert_eq!(cache.entries.borrow().len(), 1, "bounded");
    assert_eq!(cache.get(token, now).as_deref(), Some("user"), "bounded");
}
