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

use oxia_db::INVALID_OFFSET;

use super::fixtures::*;
use crate::Role;

/// The range that a stream said outlives a truncation: a stream after it that doesn't say it brings
/// the member no more. Not in the Go tests.
#[compio::test]
async fn test_follower_split_hash_range_outlives_a_truncation() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        env.append_entries(&fc, 1).end().await.unwrap();
        let stream = env.append_entries_of(&fc, 1, split_test_range());
        stream.end().await.unwrap();
        // Two streams without an entry make no follower: the leader still truncates the log
        assert_eq!(fc.settled_role().await, Role::Fenced);
        truncate(&fc, 1, INVALID_OFFSET).await.unwrap();

        let stream = env.append_entries(&fc, 1);
        let entry = add_request(1, 0, &[("a", "wal-a"), ("d", "wal-d")], 0);
        stream.add_request(entry).await;
        env.eventually(async || fc.applied_offset().await == 0)
            .await;
        assert_split_test_keys(&fc, &[("a", "wal-a")]).await;
        stream.end().await.unwrap();
        fc.close().await;
    })
    .await;
}

/// The leader of the parent truncates a member of the child before it opens the stream, which
/// says the range of the child: the member keeps no more from then on. Not in the Go tests.
#[compio::test]
async fn test_follower_split_hash_range_starts_with_the_stream() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        truncate(&fc, 1, INVALID_OFFSET).await.unwrap();

        let stream = env.append_entries_of(&fc, 1, split_test_range());
        let entry = add_request(1, 0, &[("a", "wal-a"), ("d", "wal-d")], 0);
        stream.add_request(entry).await;
        assert_eq!(stream.get_response().await, 0);
        env.eventually(async || fc.applied_offset().await == 0)
            .await;
        assert_eq!(fc.settled_role().await, Role::Follower);
        assert_split_test_keys(&fc, &[("a", "wal-a")]).await;
        stream.end().await.unwrap();

        // A stream of another range takes its place, and the member still follows
        let mut other = split_test_range();
        other.as_mut().unwrap().hash_range.max = u32::MAX;
        let stream = env.append_entries_of(&fc, 1, other);
        let entry = add_request(1, 1, &[("d", "wal-d")], 1);
        env.eventually(async || is_streaming(&fc).await).await;
        assert_eq!(fc.settled_role().await, Role::Follower);
        stream.add_request(entry).await;
        env.eventually(async || fc.applied_offset().await == 1)
            .await;
        assert_split_test_keys(&fc, &[("a", "wal-a"), ("d", "wal-d")]).await;
        stream.end().await.unwrap();
        fc.close().await;
    })
    .await;
}
