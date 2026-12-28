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

use std::path::Path;
use std::pin::pin;
use std::rc::Rc;
use std::time::Duration;

use buffa::Message;
use oxia_async::CancellationToken;
use oxia_ds_db::kvstore::tests::DirFs;
use oxia_ds_db::tests::{
    batch_key, get, get_value, notification_keys, put, put_raw, puts, read_notifications,
    write_entry,
};
use oxia_ds_db::{Database, DatabaseReader, INVALID_OFFSET, INVALID_TERM, TermConfig};
use oxia_proto::io::oxia::proto::v1::{
    HashRange, NotificationBatch, NotificationEntry, PutRequest,
};
use oxia_proto::replication::{Append, Feature};
use roble::sim::SimFs;

use super::fixtures::*;
use crate::error::ShardError;
use crate::log::tests::TempDir;
use crate::state::leader::tests::{become_leader, follower_head};
use crate::{Leadership, Role, ShardControl, ShardReplication, SplitRange};

#[compio::test]
async fn test_follower_split_hash_range_filtering() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        env.install_split_test_snapshot(&fc, split_test_range(), 1, &TermConfig::default())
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
        env.eventually(async || fc.applied_offset().await == 7)
            .await;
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
        fc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_follower_split_snapshot_filter_survives_crash() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        env.install_split_test_snapshot(&fc, split_test_range(), 1, &TermConfig::default())
            .await;

        let crashed = env.crash(fc);
        let fc = crashed.open().await;
        assert_eq!(fc.applied_offset().await, 5);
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
        fc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_follower_split_replay_after_crash_keeps_filter() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        env.install_split_test_snapshot(&fc, split_test_range(), 1, &TermConfig::default())
            .await;
        let stream = env.append_entries_of(&fc, 1, split_test_range());
        stream
            .add_request(add_request(1, 6, &[("a", "wal-a"), ("d", "wal-d")], -1))
            .await;
        stream
            .add_request(add_request(1, 7, &[("f", "wal-f"), ("c", "wal-c")], 7))
            .await;
        env.eventually(async || fc.applied_offset().await == 7)
            .await;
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
        lc.close().await;

        let fc = crashed.open().await;
        assert_split_test_keys(&fc, &expected).await;
        fc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_follower_split_hash_range_ends_at_new_term() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        env.install_split_test_snapshot(&fc, split_test_range(), 1, &TermConfig::default())
            .await;

        new_term(&fc, 2).await.unwrap();
        // A late stream of the parent, which the child refuses with its range
        let late = env.append_entries_of(&fc, 1, split_test_range());
        let err = late.end().await.unwrap_err();
        assert!(matches!(err, ShardError::TermInvalid { .. }), "{err}");
        let stream = env.append_entries(&fc, 2);
        stream
            .add_request(add_request(2, 6, &[("a", "child-a"), ("d", "child-d")], 6))
            .await;
        env.eventually(async || fc.applied_offset().await == 6)
            .await;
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
        delete(&fc, 2).await.unwrap();

        // Nor does a snapshot of the next term have the range
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        env.install_split_test_snapshot(&fc, split_test_range(), 1, &TermConfig::default())
            .await;
        new_term(&fc, 2).await.unwrap();
        env.install_split_test_snapshot(&fc, None, 2, &TermConfig::default())
            .await;
        let all: Vec<_> = SPLIT_TEST_KEYS
            .iter()
            .map(|key| (*key, format!("snapshot-{key}")))
            .collect();
        let all: Vec<_> = all.iter().map(|(k, v)| (*k, v.as_str())).collect();
        assert_split_test_keys(&fc, &all).await;

        // Nor does it filter the entries of the parent's term any more
        let stream = env.append_entries(&fc, 2);
        let entry = Append {
            term: 2,
            ..add_request(1, 6, &[("d", "term-1")], 6)
        };
        stream.add_request(entry).await;
        env.eventually(async || fc.applied_offset().await == 6)
            .await;
        assert_eq!(read_value(&fc, "d").await.as_deref(), Some("term-1"));
        stream.end().await.unwrap();
        fc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_follower_controller_install_snapshot_fails_when_split_filter_fails() {
    let _logged = log_to_nowhere();
    let mut failed = false;
    for n in 1..=200 {
        let result = {
            let env = Env::sim();
            let fc = env.open().await;
            new_term(&fc, 1).await.unwrap();
            let chunks = env
                .split_test_snapshot_chunks(1, &TermConfig::default())
                .await;
            env.fs.fail_at(n);
            let result = env
                .install_snapshot_of(&fc, split_test_range(), &chunks)
                .await;
            env.fs.stop_failing();
            let status = fc.get_status().await.unwrap();
            fc.close().await;
            (result, status)
        };
        match result {
            (Err(ShardError::ChangeFailed { context, .. }), status)
                if context == "failed to filter snapshot for split" =>
            {
                // Not in the Go tests: it has what it had, and none of the snapshot
                assert_eq!(status.role, Role::Fenced);
                assert_eq!(status.commit_offset, INVALID_OFFSET);
                failed = true;
            }
            (Err(_) | Ok(()), _) => {}
        }
    }
    assert!(failed, "the filter never failed");
}

/// A crash of the machine at any operation of the install leaves the member of a split child nothing,
/// or the snapshot with the range of the child alone. It tells the offset of the snapshot from then
/// on, and the split goes on without the parent once its members do. Not in the Go tests.
#[test]
fn test_follower_split_snapshot_has_its_range_after_any_crash() {
    let deferred = TermConfig {
        features: vec![Feature::FEATURE_SPLIT_DEFERRED_FILTER.into()],
        ..TermConfig::default()
    };
    for config in [TermConfig::default(), deferred] {
        let mut installed = Vec::new();
        for n in 1.. {
            let (completed, has_snapshot) = crash_as_a_child_installs(&config, n);
            installed.push(has_snapshot);
            if completed {
                break;
            }
        }
        assert!(installed.is_sorted(), "{installed:?}");
        assert_eq!((installed[0], installed.last()), (false, Some(&true)));
    }
}

/// Crashes a member of a split child at the operation `n` of the install of the snapshot of its
/// parent, whose term has `config`. Returns whether the install completed before, and whether the
/// member then has the snapshot.
fn crash_as_a_child_installs(config: &TermConfig, n: u64) -> (bool, bool) {
    let base_dir = Path::new("");
    let leader_wal_dir = Rc::new(TempDir::new("split-leader"));
    let chunks = run_a_life(DirFs::default(), base_dir, &leader_wal_dir, async |env| {
        env.split_test_snapshot_chunks(1, config).await
    });
    let (fs, wal_dir) = (DirFs::default(), Rc::new(TempDir::new("split-crash")));
    let completed = run_a_life(fs.clone(), base_dir, &wal_dir, async |env| {
        let (shard, files) = env.open_files().await;
        shard.begin(files);
        let (_caller, (requests, replies), _sender) = env.send_snapshot(&chunks);
        let install = shard.install_snapshot(INVALID_TERM, split_test_range(), requests, replies);
        let installed = env.fs.stop_at(n, install).await;
        env.fs.crash();
        std::mem::forget(shard);
        let completed = installed.is_some();
        if let Some(installed) = installed {
            installed.unwrap();
        }
        completed
    });
    let has_snapshot = run_a_life(fs, base_dir, &wal_dir, async |env| {
        let fc = env.open().await;
        let commit_offset = fc.get_status().await.unwrap().commit_offset;
        let records = if commit_offset == INVALID_OFFSET {
            &[][..]
        } else {
            &[
                ("a", "snapshot-a"),
                ("b", "snapshot-b"),
                ("c", "snapshot-c"),
                ("e", "snapshot-e"),
            ]
        };
        assert_split_test_keys(&fc, records).await;
        fc.close().await;
        !records.is_empty()
    });
    (completed, has_snapshot)
}

/// A split child installs its parent's snapshot, and filters it, whatever the
/// number of the notifications that a batch of it carries, as Go decodes it
/// with no limit on them. Not in the Go tests.
#[compio::test]
async fn test_follower_split_snapshot_filters_batches_of_any_size() {
    let offset = SPLIT_TEST_KEYS.len() as i64;
    let batch = NotificationBatch {
        offset,
        ..NotificationBatch::default()
    };
    // More notifications, of an empty key, than buffa decodes by default,
    // then one of "d", which the child doesn't keep
    let notifications = buffa::DEFAULT_ELEMENT_MEMORY_LIMIT / size_of::<NotificationEntry>() + 1;
    let kept = [batch.encode_to_vec(), [0x22, 0x00].repeat(notifications)].concat();
    let batch = [&kept[..], &[0x22, 0x03, 0x0a, 0x01, b'd']].concat();
    let chunks = run_on(SimFs::new(), Path::new(""), async |env| {
        let db = env.open_leader_db().await;
        put_raw(&db, &batch_key(offset), &batch).await;
        db.close().await.unwrap();
        let config = TermConfig {
            notifications_enabled: true,
            ..TermConfig::default()
        };
        env.split_test_snapshot_chunks(1, &config).await
    })
    .await;
    simulate(async move |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let installed = env.install_snapshot_of(&fc, split_test_range(), &chunks);
        installed.await.unwrap();

        let mut reader = fc.db().await.unwrap().notifications(offset - 1);
        let batches = reader.next().await.unwrap();
        let (first, batch) = batches.iter().next().unwrap();
        assert_eq!(first, offset);
        assert!(batch == kept, "the child kept other notifications");
        fc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_follower_split_deferred_filter() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let config = TermConfig {
            features: vec![Feature::FEATURE_SPLIT_DEFERRED_FILTER.into()],
            ..TermConfig::default()
        };
        env.install_split_test_snapshot(&fc, split_test_range(), 1, &config)
            .await;

        assert!(fc.db().await.unwrap().is_split_pending());
        let snapshot = [
            ("a", "snapshot-a"),
            ("b", "snapshot-b"),
            ("c", "snapshot-c"),
            ("e", "snapshot-e"),
        ];
        assert_split_test_keys(&fc, &snapshot).await;

        // The member still holds the other records, for the entries of the parent that depend on
        // them: these two puts apply, and take a version each, before the one of "a"
        let stream = env.append_entries_of(&fc, 1, split_test_range());
        let put_at = |key, version| PutRequest {
            expected_version_id: Some(version),
            ..put(key, format!("wal-{key}"))
        };
        let request = puts(vec![put_at("d", 3), put_at("f", 5)]);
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
        env.eventually(async || fc.applied_offset().await == 7)
            .await;
        let record = get(&fc.db().await.unwrap(), &get_value("a")).await.unwrap();
        assert_eq!(record.version.version_id, 8);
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

        drop(stream);
        let crashed = env.crash(fc);
        let fc = crashed.open().await;
        assert!(fc.db().await.unwrap().is_split_pending());
        assert_split_test_keys(&fc, &snapshot).await;
        fc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_follower_split_deferred_filter_notifications() {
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
            let config = TermConfig {
                notifications_enabled: true,
                features: vec![Feature::FEATURE_SPLIT_DEFERRED_FILTER.into()],
                ..TermConfig::default()
            };
            env.install_split_test_snapshot(&fc, split, 1, &config)
                .await;

            let mut reader = fc.db().await.unwrap().notifications(INVALID_OFFSET);
            let batches = read_notifications(&mut reader).await.unwrap().unwrap();
            let notified: Vec<String> = batches.iter().flat_map(notification_keys).collect();
            assert_eq!(notified, keys, "{parent_range:?}");
            fc.close().await;
        })
        .await;
    }
}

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

/// The election of a member of a split child has no time limit: its caller waits for as long as it takes. A later
/// term ends it all the same, and the member keeps its range and what it has.
#[compio::test]
async fn a_later_term_ends_the_election_of_a_split_child() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        env.install_split_test_snapshot(&fc, split_test_range(), 1, &TermConfig::default())
            .await;
        // An entry that no majority holds yet
        let stream = env.append_entries_of(&fc, 1, split_test_range());
        stream
            .add_request(add_request(1, 6, &[("a", "v")], INVALID_OFFSET))
            .await;
        assert_eq!(stream.get_response().await, 6);
        stream.end().await.unwrap();
        new_term(&fc, 2).await.unwrap();
        let provider = Rc::clone(&fc.inner.config.replication_provider);
        provider.block_truncate.set(true);
        let leadership = Leadership {
            term: 2,
            replication_factor: 2,
            followers: vec![follower_head("f1", (1, 9), None)],
            ..Leadership::default()
        };
        let caller = CancellationToken::new();
        let mut electing = pin!(fc.become_leader(&caller, leadership));
        let elected = oxia_rt::timeout(Duration::from_millis(50), electing.as_mut()).await;
        elected.expect_err("the follower answered");
        assert_eq!(provider.truncates.borrow().len(), 1);

        let fenced = oxia_rt::timeout(Duration::from_secs(5), new_term(&fc, 3)).await;
        let fenced = fenced.expect("it waits for the election").unwrap();
        assert_eq!((fenced.term, head(&fenced)), (3, (1, 6)));
        let err = electing.await.unwrap_err();
        assert!(matches!(err, ShardError::Cancelled), "{err}");
        assert_eq!(read_value(&fc, "a").await.as_deref(), Some("snapshot-a"));
        fc.close().await;
    })
    .await;
}
