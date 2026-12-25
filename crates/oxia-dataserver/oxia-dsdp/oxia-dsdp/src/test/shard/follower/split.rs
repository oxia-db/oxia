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

use oxia_proto::io::oxia::proto::v1::{NotificationEntry, PutRequest};
use oxia_proto::replication::Append;

use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::HashRange;
use oxia_proto::replication::Feature;

use super::fixtures::*;
use crate::controller::term::{Role, SplitRange};
use crate::error::ShardError;
use crate::shard::leader::tests::become_leader;
use crate::sm::tests::write_entry;
use crate::wal::INVALID_OFFSET;
use oxia_db::kvstore::{Comparison, GetBuf, IteratorOpts};
use oxia_db::tests::{batch_key, put, puts};
use oxia_db::{Db, DeferredSplitFilter, TermOptions};

#[test]
fn test_follower_split_hash_range_filtering() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        env.install_split_test_snapshot(&fc, split_test_range(), 1, &TermOptions::default())
            .await;
        assert_split_test_keys(
            &fc,
            &[
                ("a", "snapshot-a"),
                ("b", "snapshot-b"),
                ("c", "snapshot-c"),
                ("e", "snapshot-e"),
            ],
        )
        .await;

        let stream = env.append_entries_of(&fc, 1, split_test_range());
        stream
            .add_request(add_request(1, 6, &[("a", "wal-a"), ("d", "wal-d")], -1))
            .await;
        while stream.get_response().await != 6 {}
        stream
            .add_request(add_request(1, 7, &[("f", "wal-f"), ("c", "wal-c")], 7))
            .await;
        assert_eq!(stream.get_response().await, 7);
        env.eventually(|| fc.applied_offset() == 7).await;
        assert_split_test_keys(
            &fc,
            &[
                ("a", "wal-a"),
                ("b", "snapshot-b"),
                ("c", "wal-c"),
                ("e", "snapshot-e"),
            ],
        )
        .await;
        let _ = stream.cancel().await;
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_split_snapshot_filter_survives_crash() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        env.install_split_test_snapshot(&fc, split_test_range(), 1, &TermOptions::default())
            .await;

        let crashed = env.crash(fc);
        let fc = crashed.open().await;
        assert_eq!(fc.applied_offset(), 5);
        assert_split_test_keys(
            &fc,
            &[
                ("a", "snapshot-a"),
                ("b", "snapshot-b"),
                ("c", "snapshot-c"),
                ("e", "snapshot-e"),
            ],
        )
        .await;
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_split_replay_after_crash_keeps_filter() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        env.install_split_test_snapshot(&fc, split_test_range(), 1, &TermOptions::default())
            .await;
        let stream = env.append_entries_of(&fc, 1, split_test_range());
        stream
            .add_request(add_request(1, 6, &[("a", "wal-a"), ("d", "wal-d")], -1))
            .await;
        stream
            .add_request(add_request(1, 7, &[("f", "wal-f"), ("c", "wal-c")], 7))
            .await;
        env.eventually(|| fc.applied_offset() == 7).await;
        let expected = [
            ("a", "wal-a"),
            ("b", "snapshot-b"),
            ("c", "wal-c"),
            ("e", "snapshot-e"),
        ];
        assert_split_test_keys(&fc, &expected).await;

        drop(stream);
        let crashed = env.crash(fc);
        let lc = crashed.open().await;
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[]).await.unwrap();
        lc.close().await.unwrap();

        let fc = crashed.open().await;
        assert_split_test_keys(&fc, &expected).await;
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_split_hash_range_ends_at_new_term() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        env.install_split_test_snapshot(&fc, split_test_range(), 1, &TermOptions::default())
            .await;

        new_term(&fc, 2).await.unwrap();
        // A late stream of the parent, which the child refuses with its range
        let late = env.append_entries_of(&fc, 1, split_test_range());
        let err = late.end().await.unwrap_err();
        assert!(matches!(err, ShardError::InvalidTerm { .. }), "{err}");
        let stream = env.append_entries(&fc, 2);
        stream
            .add_request(add_request(2, 6, &[("a", "child-a"), ("d", "child-d")], 6))
            .await;
        env.eventually(|| fc.applied_offset() == 6).await;
        assert_split_test_keys(
            &fc,
            &[
                ("a", "child-a"),
                ("b", "snapshot-b"),
                ("c", "snapshot-c"),
                ("d", "child-d"),
                ("e", "snapshot-e"),
            ],
        )
        .await;

        stream.end().await.unwrap();
        env.install_split_test_snapshot(&fc, None, 2, &TermOptions::default())
            .await;
        let all: Vec<_> = SPLIT_TEST_KEYS
            .iter()
            .map(|key| (*key, format!("snapshot-{key}")))
            .collect();
        let all: Vec<_> = all.iter().map(|(k, v)| (*k, v.as_str())).collect();
        assert_split_test_keys(&fc, &all).await;
        assert_eq!(fc.db().unwrap().split_filter(), None);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_install_snapshot_fails_when_split_filter_fails() {
    logged_test(|runtime| async move {
        let mut failed = false;
        for n in 1..=200 {
            let result = {
                let env = Env::sim(runtime.clone());
                let fc = env.open().await;
                new_term(&fc, 1).await.unwrap();
                let chunks = env
                    .split_test_snapshot_chunks(1, &TermOptions::default())
                    .await;
                env.fs.fail_at(n);
                let result = env
                    .install_snapshot_of(&fc, split_test_range(), &chunks)
                    .await;
                env.fs.stop_failing();
                let status = fc.role();
                let _ = fc.close().await;
                (result, status)
            };
            match result {
                (Err(ShardError::Unavailable { context, .. }), status)
                    if context == "failed to filter snapshot for split" =>
                {
                    assert_ne!(status, Role::Follower);
                    failed = true;
                }
                (Err(_) | Ok(()), _) => {}
            }
        }
        assert!(failed, "the filter never failed");
    });
}

/// A split child installs its parent's snapshot, and filters it, whatever the
/// number of the notifications that a batch of it carries, as Go decodes it
/// with no limit on them. Not in the Go tests.
#[test]
fn test_follower_split_snapshot_filters_batches_of_any_size() {
    simulate(async |env| {
        // More notifications, of an empty key, than buffa decodes by default,
        // then one of "d", which the child doesn't keep
        let notifications =
            buffa::DEFAULT_ELEMENT_MEMORY_LIMIT / size_of::<NotificationEntry>() + 1;
        let kept = [0x22, 0x00].repeat(notifications);
        let dropped = [0x22, 0x03, 0x0a, 0x01, b'd'];
        let key = batch_key(SPLIT_TEST_KEYS.len() as i64);
        let sorting = Some(Encoder::Hierarchical);
        let parent = Db::open(&env.leader_kv, NAMESPACE, SHARD, sorting)
            .await
            .unwrap();
        let mut batch = parent.raw_kv().write_batch();
        batch
            .put(&key, &[&kept[..], &dropped[..]].concat())
            .unwrap();
        batch.commit().await.unwrap();
        parent.close().await.unwrap();

        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        env.install_split_test_snapshot(&fc, split_test_range(), 1, &TermOptions::default())
            .await;

        let (db, mut buf) = (fc.db().unwrap(), GetBuf::new());
        let opts = IteratorOpts::SHOW_INTERNAL_KEYS;
        let found = db.raw_kv().get(&key, Comparison::Equal, opts, &mut buf);
        assert!(found.await.unwrap());
        assert!(buf.value() == kept, "the child kept other notifications");
        drop(db);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_split_deferred_filter() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let options = TermOptions {
            features: vec![Feature::FEATURE_SPLIT_DEFERRED_FILTER.into()],
            ..TermOptions::default()
        };
        env.install_split_test_snapshot(&fc, split_test_range(), 1, &options)
            .await;

        let range = split_test_hash_range();
        let expected_filter = DeferredSplitFilter {
            min_hash: range.min,
            max_hash: range.max,
            parent_term: 1,
            cursor: Vec::new(),
        };
        let db = fc.db().unwrap();
        assert_eq!(
            db.deferred_split_filter().as_deref(),
            Some(&expected_filter)
        );
        assert_eq!(db.split_filter(), None);
        let snapshot = [
            ("a", "snapshot-a"),
            ("b", "snapshot-b"),
            ("c", "snapshot-c"),
            ("e", "snapshot-e"),
        ];
        assert_split_test_keys(&fc, &snapshot).await;
        for key in ["d", "f"] {
            let mut buf = GetBuf::new();
            let found = db
                .raw_kv()
                .get(
                    key.as_bytes(),
                    Comparison::Equal,
                    IteratorOpts::NO_INTERNAL_KEYS,
                    &mut buf,
                )
                .await
                .unwrap();
            assert!(found, "{key}");
        }

        let stream = env.append_entries_of(&fc, 1, split_test_range());
        let request = puts(vec![PutRequest {
            expected_version_id: Some(3),
            ..put("d", "wal-d")
        }]);
        let mut entry = write_entry(6, request);
        entry.term = 1;
        stream
            .add_request(Append {
                term: 1,
                entry: entry.into(),
                commit_offset: INVALID_OFFSET,
                ..Append::default()
            })
            .await;
        stream
            .add_request(add_request(1, 7, &[("a", "wal-a")], 7))
            .await;
        env.eventually(|| fc.applied_offset() == 7).await;
        let db = fc.db().unwrap();
        let response = oxia_db::tests::get(&db, &oxia_db::tests::get_value("a"))
            .await
            .unwrap();
        assert_eq!(response.version.version_id, 7);
        assert_split_test_keys(
            &fc,
            &[
                ("a", "wal-a"),
                ("b", "snapshot-b"),
                ("c", "snapshot-c"),
                ("e", "snapshot-e"),
            ],
        )
        .await;

        drop((stream, db));
        let crashed = env.crash(fc);
        let fc = crashed.open().await;
        let filter = fc.db().unwrap().deferred_split_filter();
        assert_eq!(filter.as_deref(), Some(&expected_filter));
        assert_split_test_keys(&fc, &snapshot).await;
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_split_deferred_filter_notifications() {
    let parent = HashRange {
        min: 0,
        max: 0x7fff_ffff,
        ..HashRange::default()
    };
    let cases = [
        (Some(parent), vec!["b", "c", "d", "f"]),
        (None, SPLIT_TEST_KEYS.to_vec()),
    ];
    for (parent_range, keys) in cases {
        simulate(async move |env| {
            let fc = env.open().await;
            new_term(&fc, 1).await.unwrap();
            let child = HashRange {
                min: 0x4000_0000,
                max: 0x7fff_ffff,
                ..HashRange::default()
            };
            let split = Some(SplitRange {
                hash_range: child,
                parent_hash_range: parent_range.clone(),
            });
            let options = TermOptions {
                notifications_enabled: true,
                features: vec![Feature::FEATURE_SPLIT_DEFERRED_FILTER.into()],
                ..TermOptions::default()
            };
            env.install_split_test_snapshot(&fc, split, 1, &options)
                .await;

            let db = fc.db().unwrap();
            let mut reader = db.notifications_reader(0);
            let batches = oxia_db::tests::read_notifications(&db, &mut reader)
                .await
                .unwrap()
                .unwrap();
            let notified: Vec<String> = batches
                .iter()
                .flat_map(oxia_db::tests::notification_keys)
                .collect();
            assert_eq!(notified, keys, "{parent_range:?}");
            drop(db);
            fc.close().await.unwrap();
        });
    }
}

/// The leader of the parent truncates a member of the child before it opens the stream, which
/// says the range of the child: the member keeps no more from then on. Not in the Go tests.
#[test]
fn test_follower_split_hash_range_starts_with_the_stream() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        truncate(&fc, 1, INVALID_OFFSET).await.unwrap();

        let stream = env.append_entries_of(&fc, 1, split_test_range());
        let entry = add_request(1, 0, &[("a", "wal-a"), ("d", "wal-d")], 0);
        stream.add_request(entry).await;
        assert_eq!(stream.get_response().await, 0);
        env.eventually(|| fc.applied_offset() == 0).await;
        assert_eq!(fc.role(), Role::Follower);
        assert_split_test_keys(&fc, &[("a", "wal-a")]).await;
        stream.end().await.unwrap();
        fc.close().await.unwrap();
    });
}
