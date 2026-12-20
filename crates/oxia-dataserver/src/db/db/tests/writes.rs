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

/// The puts and the deletions of a write check the versions they expect, and
/// see the operations before them in the write.
#[test]
fn test_db_simple() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let request = WriteRequest {
            puts: vec![
                // Succeeds: no version check
                put("a", "0"),
                // Succeeds: asserting that the key does not exist
                PutRequest {
                    expected_version_id: Some(-1),
                    ..put("b", "1")
                },
                // Fails: the version would mean that the key exists
                PutRequest {
                    expected_version_id: Some(0),
                    ..put("c", "2")
                },
                PutRequest {
                    expected_version_id: Some(0),
                    ..put("d", "3")
                },
                // Succeeds: asserting that the key does not exist
                PutRequest {
                    expected_version_id: Some(-1),
                    ..put("c", "1")
                },
            ],
            deletes: vec![
                // Fails: the key doesn't exist
                DeleteRequest {
                    expected_version_id: Some(-1),
                    ..delete("non-existing")
                },
                // Fails: the version doesn't match
                DeleteRequest {
                    expected_version_id: Some(1),
                    ..delete("c")
                },
                // Succeeds: the key was put in the write
                DeleteRequest {
                    expected_version_id: Some(2),
                    ..delete("c")
                },
                // Fails: the key was just deleted
                delete("c"),
            ],
            ..Default::default()
        };
        let response = write(&db, &request, 0).await.unwrap();
        let unexpected = Status::UNEXPECTED_VERSION_ID;
        assert_eq!(
            put_results(&response),
            [
                (Status::OK, Some((0, 0))),
                (Status::OK, Some((1, 0))),
                (unexpected, None),
                (unexpected, None),
                (Status::OK, Some((2, 0))),
            ]
        );
        assert_eq!(
            delete_statuses(&response),
            [
                Status::KEY_NOT_FOUND,
                unexpected,
                Status::OK,
                Status::KEY_NOT_FOUND
            ]
        );
        db.close().await.unwrap();
    });
}

/// The database records Go's metrics of its writes and its reads, and of the
/// notifications read, under the labels of its shard.
#[test]
#[cfg_attr(compio_sim, ignore = "sim: process metrics read procfs")]
fn test_db_records_its_metrics() {
    simulate(async move |stores| {
        let db = Db::open(&stores.factory, "db-metrics", 1, Some(Encoder::Natural))
            .await
            .unwrap();
        let request = WriteRequest {
            puts: vec![put("a", "0"), put("b", "1")],
            deletes: vec![delete("a")],
            delete_ranges: vec![delete_range("x", "y")],
            ..Default::default()
        };
        write(&db, &request, 0).await.unwrap();
        get(&db, &get_value("b")).await.unwrap();
        list(&db, &list_range("a", "z")).await;
        range_scan(&db, &RangeScanRequest::default()).await;
        drop(db.list_prefix(b"x", b"").unwrap());
        db.get_sequence_updates(b"seq").await.unwrap();
        let mut reader = db.notifications_reader(0);
        let mut batches = NotificationBatches::default();
        assert!(
            db.read_next_notifications(&mut reader, &mut batches)
                .await
                .unwrap()
        );

        let value = |name| kv_metric(name, "db-metrics");
        for (name, expected) in [
            ("oxia_server_db_puts_count_total", 2.0),
            ("oxia_server_db_deletes_count_total", 1.0),
            ("oxia_server_db_delete_ranges_count_total", 1.0),
            ("oxia_server_db_gets_count_total", 1.0),
            ("oxia_server_db_lists_count_total", 2.0),
            ("oxia_server_db_range_scans_count_total", 1.0),
            ("oxia_server_db_get_sequence_updates_count_total", 1.0),
            ("oxia_server_db_batch_write_latency_seconds_count", 1.0),
            ("oxia_server_db_get_latency_seconds_count", 1.0),
            ("oxia_server_db_list_latency_seconds_count", 3.0),
            ("oxia_server_notifications_read_batches_count_total", 1.0),
            (
                "oxia_server_notifications_read_count_total",
                batches.notifications() as f64,
            ),
        ] {
            assert_eq!(value(name), Some(expected), "{name}");
        }
        let bytes = value("oxia_server_notifications_read_bytes_total").unwrap();
        assert!(bytes > 0.0, "{bytes}");
        db.close().await.unwrap();
    });
}

#[test]
fn test_db_same_key_mutations() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let (t0, t1) = (1000, 2000);
        let request = puts(vec![put("k1", "v0")]);
        let response = write_with(&db, &request, 0, t0, &mut NoOpCallback)
            .await
            .unwrap();
        assert_eq!(status(response.puts[0].status), Status::OK);
        let version = response.puts[0].version.as_option().unwrap();
        assert_eq!(version.version_id, 0);
        assert_eq!(
            (version.created_timestamp, version.modified_timestamp),
            (t0, t0)
        );

        let request = WriteRequest {
            puts: vec![
                // Succeeds: the version is right
                PutRequest {
                    expected_version_id: Some(0),
                    ..put("k1", "v1")
                },
                // Fails: the version is now 1
                PutRequest {
                    expected_version_id: Some(0),
                    ..put("k1", "v2")
                },
            ],
            // Fails: the version is now 1
            deletes: vec![DeleteRequest {
                expected_version_id: Some(0),
                ..delete("k1")
            }],
            ..Default::default()
        };
        let response = write_with(&db, &request, 1, t1, &mut NoOpCallback)
            .await
            .unwrap();
        assert_eq!(status(response.puts[0].status), Status::OK);
        let version = response.puts[0].version.as_option().unwrap();
        let version_id = version.version_id;
        assert_eq!(version.modifications_count, 1);
        assert_eq!(
            (version.created_timestamp, version.modified_timestamp),
            (t0, t1)
        );
        assert_eq!(
            status(response.puts[1].status),
            Status::UNEXPECTED_VERSION_ID
        );
        assert!(response.puts[1].version.is_unset());
        assert_eq!(delete_statuses(&response), [Status::UNEXPECTED_VERSION_ID]);

        // The record of v1, with its value, and without
        for request in [get_value("k1"), get_by("k1", KeyComparisonType::EQUAL)] {
            let found = get(&db, &request).await.unwrap();
            assert_eq!(status(found.status), Status::OK);
            let version = found.version.as_option().unwrap();
            assert_eq!(version.version_id, version_id);
            assert_eq!(
                (version.created_timestamp, version.modified_timestamp),
                (t0, t1)
            );
            let value = request.include_value.then(|| b"v1".to_vec());
            assert_eq!(found.value, value);
        }

        // A key that is not there
        let found = get(&db, &get_value("non-existing")).await.unwrap();
        assert_eq!(status(found.status), Status::KEY_NOT_FOUND);
        assert!(found.version.is_unset());
        assert_eq!(found.value, None);
        db.close().await.unwrap();
    });
}

#[test]
fn test_db_retried_put_in_the_same_write_is_notified_as_modified() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Hierarchical).await;
        let key = "/runs/r/notification/key-00004944";
        write(&db, &puts(vec![put(key, "v0")]), 0).await.unwrap();
        let request = WriteRequest {
            deletes: vec![delete(key)],
            ..Default::default()
        };
        let response = write(&db, &request, 1).await.unwrap();
        assert_eq!(delete_statuses(&response), [Status::OK]);

        let request = puts(vec![put(key, "v1"), put(key, "v1")]);
        let response = write(&db, &request, 2).await.unwrap();
        assert_eq!(
            put_results(&response),
            [(Status::OK, Some((1, 0))), (Status::OK, Some((2, 1)))]
        );
        let batch = notification_batch(&db, 2).await.unwrap();
        let modified = (
            key.to_string(),
            NotificationType::KEY_MODIFIED,
            Some(2),
            None,
        );
        assert_eq!(summary(&batch).3, [modified]);
        db.close().await.unwrap();
    });
}

#[test]
fn test_db_random_writes_match_a_model() {
    for (seed, encoder) in [(1, Encoder::Hierarchical), (2, Encoder::Natural)] {
        simulate(async move |stores| {
            let mut random = Lcg(seed);
            let key = |index: u64| format!("/runs/r/notification/key-{index:08}");
            let mut model = std::collections::BTreeMap::<String, i64>::new();
            let mut db = stores.open(encoder).await;
            for offset in 0..3000 {
                let mut request = WriteRequest::default();
                let mut ranges = Vec::new();
                for _ in 0..=random.below(4) {
                    match random.below(10) {
                        0..=5 => request.puts.push(put(key(random.below(400)), "v")),
                        6..=8 => request.deletes.push(delete(&key(random.below(400)))),
                        _ => {
                            let start = random.below(400);
                            ranges.push((key(start), key(start + random.below(300))));
                        }
                    }
                }
                let mut expected_counts = Vec::new();
                for put in &request.puts {
                    let key = text(&put.key);
                    let count = model.get(&key).map_or(0, |count| count + 1);
                    model.insert(key, count);
                    expected_counts.push(count);
                }
                let expected_found: Vec<_> = request
                    .deletes
                    .iter()
                    .map(|delete| model.remove(&text(&delete.key)).is_some())
                    .collect();
                for (start, end) in &ranges {
                    model.retain(|key, _| key < start || key >= end);
                    request.delete_ranges.push(delete_range(start, end));
                }

                let response = write(&db, &request, offset).await.unwrap();
                let counts: Vec<_> = response
                    .puts
                    .iter()
                    .map(|put| put.version.as_option().unwrap().modifications_count)
                    .collect();
                assert_eq!(counts, expected_counts, "offset {offset}");
                let found: Vec<_> = delete_statuses(&response)
                    .into_iter()
                    .map(|status| status == Status::OK)
                    .collect();
                assert_eq!(found, expected_found, "offset {offset}");
                match random.below(50) {
                    0 => db.kv.flush().await.unwrap(),
                    1 => {
                        db.close().await.unwrap();
                        db = stores.open(encoder).await;
                    }
                    _ => {}
                }
            }
            let expected: Vec<_> = model.into_keys().collect();
            assert_eq!(list_all(&db).await, expected);
            db.close().await.unwrap();
        });
    }
}

/// Each put of a key takes the next version id, and counts one more
/// modification.
#[test]
fn test_db_version_id() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let request = puts(vec![put("a", "0"), put("a", "1"), put("a", "2")]);
        let response = write(&db, &request, 0).await.unwrap();
        assert_eq!(
            put_results(&response),
            [
                (Status::OK, Some((0, 0))),
                (Status::OK, Some((1, 1))),
                (Status::OK, Some((2, 2))),
            ]
        );
        db.close().await.unwrap();
    });
}

/// Two writes that start together apply one after the other, in the order
/// they started: the second waits while the first's commit waits on the disk,
/// and takes the version id after its own.
#[test]
fn test_db_concurrent_writes() {
    simulate_with_wal(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        stores.fs.pause_at(1);
        let (first, second) = (puts(vec![put("a", "0")]), puts(vec![put("a", "1")]));
        let results = {
            let mut first = pin!(write(&db, &first, 0));
            let mut second = pin!(write(&db, &second, 1));
            let (mut first_done, mut second_done) = (None, None);
            let mut second_waits = 0;
            poll_fn(|cx| {
                if first_done.is_none()
                    && let Poll::Ready(result) = first.as_mut().poll(cx)
                {
                    first_done = Some(result);
                }
                if second_done.is_none() {
                    match second.as_mut().poll(cx) {
                        Poll::Ready(result) => second_done = Some(result),
                        Poll::Pending => second_waits += 1,
                    }
                }
                if first_done.is_some() && second_done.is_some() {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
            .await;
            assert!(second_waits > 0, "the second write never waited");
            [first_done.unwrap().unwrap(), second_done.unwrap().unwrap()]
        };
        assert_eq!(put_results(&results[0]), [(Status::OK, Some((0, 0)))]);
        assert_eq!(put_results(&results[1]), [(Status::OK, Some((1, 1)))]);
        assert_eq!(db.read_commit_offset().await.unwrap(), 1);
        db.close().await.unwrap();
    });
}

#[test]
fn test_db_get_while_write_waits() {
    simulate_with_wal(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        write(&db, &puts(vec![put("a", "0")]), 0).await.unwrap();
        let checksum = db.checksum();
        stores.fs.pause_at(1);
        let request = puts(vec![put("a", "1")]);
        let response = {
            let mut waiting = pin!(write(&db, &request, 1));
            assert!(poll_now(waiting.as_mut()).is_pending());

            assert_eq!(value_of(&get(&db, &get_value("a")).await.unwrap()), "0");
            assert_eq!(db.read_commit_offset().await.unwrap(), 0);
            assert_eq!(db.checksum(), checksum);

            waiting.await.unwrap()
        };
        assert_eq!(put_results(&response), [(Status::OK, Some((1, 1)))]);
        assert_eq!(value_of(&get(&db, &get_value("a")).await.unwrap()), "1");
        db.close().await.unwrap();
    });
}

/// A write that fails takes no version id: the next one takes them from where
/// the last write committed left them.
#[test]
fn test_db_version_id_with_error() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let mut callback = FakeCallback::failure();
        let request = puts(vec![
            put("/version-id/success", "3"),
            put(FAILURE_KEY, "0"),
            put(FAILURE_KEY, "2"),
        ]);
        write_with(&db, &request, 0, 0, &mut callback)
            .await
            .unwrap_err();

        let request = puts(vec![put("a", "0"), put("b", "1"), put("c", "2")]);
        let response = write_with(&db, &request, 0, 0, &mut callback)
            .await
            .unwrap();
        assert_eq!(
            put_results(&response),
            [
                (Status::OK, Some((0, 0))),
                (Status::OK, Some((1, 0))),
                (Status::OK, Some((2, 0))),
            ]
        );
        db.close().await.unwrap();
    });
}

/// A put can set its version id and its modifications count. The version id
/// it sets takes none from the sequence of the others.
#[test]
fn test_db_override_version_id() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let request = puts(vec![PutRequest {
            override_version_id: Some(100),
            override_modifications_count: Some(5),
            ..put("a", "v0")
        }]);
        let response = write(&db, &request, 0).await.unwrap();
        assert_eq!(put_results(&response), [(Status::OK, Some((100, 5)))]);
        let found = get(&db, &get_value("a")).await.unwrap();
        assert_eq!(status(found.status), Status::OK);
        let version = found.version.as_option().unwrap();
        assert_eq!((version.version_id, version.modifications_count), (100, 5));
        assert_eq!(found.value.as_deref(), Some(&b"v0"[..]));

        // The next version id is the first
        let response = write(&db, &puts(vec![put("b", "v1")]), 1).await.unwrap();
        assert_eq!(put_results(&response), [(Status::OK, Some((0, 0)))]);

        // A put can expect the version id that was set, and counts one more
        // modification than the count that was set
        let request = puts(vec![PutRequest {
            expected_version_id: Some(100),
            ..put("a", "v2")
        }]);
        let response = write(&db, &request, 2).await.unwrap();
        assert_eq!(put_results(&response), [(Status::OK, Some((1, 6)))]);

        // The version id alone: a new key, with no modification
        let request = puts(vec![PutRequest {
            override_version_id: Some(200),
            ..put("c", "v3")
        }]);
        let response = write(&db, &request, 3).await.unwrap();
        assert_eq!(put_results(&response), [(Status::OK, Some((200, 0)))]);
        db.close().await.unwrap();
    });
}

/// With `FEATURE_ORDERED_WRITES`, the operations of a write apply in the
/// order of their indexes, which the client issued them in: put(k, v1),
/// delete(k), put(k, v2) expecting k not to exist, put(r/1), delete-range(r/),
/// put(r/2). Without the feature, or without the indexes, the puts apply
/// first, then the deletions, then the range deletions. The responses stay
/// grouped by kind, in the order of the requests.
#[test]
fn test_db_ordered_writes() {
    let request = |with_op_index: bool| {
        let op_index = |i| if with_op_index { i } else { 0 };
        WriteRequest {
            puts: vec![
                PutRequest {
                    op_index: op_index(0),
                    ..put("k", "v1")
                },
                PutRequest {
                    expected_version_id: Some(-1),
                    op_index: op_index(2),
                    ..put("k", "v2")
                },
                PutRequest {
                    op_index: op_index(3),
                    ..put("r/1", "r1")
                },
                PutRequest {
                    op_index: op_index(5),
                    ..put("r/2", "r2")
                },
            ],
            deletes: vec![DeleteRequest {
                op_index: op_index(1),
                ..delete("k")
            }],
            delete_ranges: vec![DeleteRangeRequest {
                op_index: op_index(4),
                ..delete_range("r/", "r/~")
            }],
            ..Default::default()
        }
    };
    let ok = Status::OK;
    let legacy = [ok, Status::UNEXPECTED_VERSION_ID, ok, ok];
    let cases = [
        ("feature disabled", false, true, legacy, vec![]),
        ("no op index", true, false, legacy, vec![]),
        (
            "ordered",
            true,
            true,
            [ok; 4],
            vec![("k", "v2"), ("r/2", "r2")],
        ),
    ];
    for (name, enabled, with_op_index, expected_statuses, values) in cases {
        simulate(async move |stores| {
            let db = stores.open(Encoder::Natural).await;
            if enabled {
                db.enable_feature(Feature::FEATURE_ORDERED_WRITES);
            }
            let response = write(&db, &request(with_op_index), 0).await.unwrap();
            assert_eq!(put_statuses(&response), expected_statuses, "{name}");
            assert_eq!(delete_statuses(&response), [ok], "{name}");
            assert_eq!(delete_range_statuses(&response), [ok], "{name}");

            for key in ["k", "r/1", "r/2"] {
                let found = get(&db, &get_value(key)).await.unwrap();
                match values.iter().find(|(k, _)| *k == key) {
                    Some((_, value)) => {
                        assert_eq!(status(found.status), ok, "{name}: {key}");
                        assert_eq!(found.value.as_deref(), Some(value.as_bytes()), "{name}");
                    }
                    None => {
                        assert_eq!(status(found.status), Status::KEY_NOT_FOUND, "{name}: {key}");
                    }
                }
            }
            db.close().await.unwrap();
        });
    }
}
