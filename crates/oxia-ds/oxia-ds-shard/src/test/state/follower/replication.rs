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

use oxia_error::Code;

use super::fixtures::*;
use crate::Role;
use crate::error::ShardError;
use oxia_ds_db::tests::record_term;
use oxia_ds_db::{Database, INVALID_OFFSET, INVALID_TERM, TermConfig};

#[compio::test]
async fn test_follower_duplicate_entry_ack_after_reconnect() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();

        let stream = env.append_entries(&fc, 1);
        for i in 0..10 {
            stream
                .add_request(add_request(1, i, &[("a", "0")], INVALID_OFFSET))
                .await;
            assert_eq!(stream.get_response().await, i);
        }
        assert!(matches!(
            stream.cancel().await,
            Err(ShardError::StreamEnded)
        ));

        let stream = env.append_entries(&fc, 1);
        for i in 0..10 {
            stream
                .add_request(add_request(1, i, &[("a", "0")], INVALID_OFFSET))
                .await;
        }
        for i in 0..10 {
            assert_eq!(stream.get_response().await, i);
        }
        stream
            .add_request(add_request(1, 10, &[("a", "1")], INVALID_OFFSET))
            .await;
        assert_eq!(stream.get_response().await, 10);
        assert!(matches!(
            stream.cancel().await,
            Err(ShardError::StreamEnded)
        ));
        fc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_follower_duplicate_entry_ack_concurrent_appends() {
    const NUM_ENTRIES: i64 = 100;
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();

        let stream = env.append_entries(&fc, 1);
        for i in 0..NUM_ENTRIES {
            stream
                .add_request(add_request(1, i, &[("a", "0")], INVALID_OFFSET))
                .await;
        }
        for i in 0..NUM_ENTRIES {
            assert_eq!(stream.get_response().await, i);
        }
        assert!(matches!(
            stream.cancel().await,
            Err(ShardError::StreamEnded)
        ));

        let stream = env.append_entries(&fc, 1);
        for i in 0..2 * NUM_ENTRIES {
            stream
                .add_request(add_request(1, i, &[("a", "0")], INVALID_OFFSET))
                .await;
        }
        for i in 0..2 * NUM_ENTRIES {
            assert_eq!(stream.get_response().await, i);
        }
        assert!(matches!(
            stream.cancel().await,
            Err(ShardError::StreamEnded)
        ));
        fc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_follower_controller_reject_entries_with_different_term() {
    simulate(async |env| {
        let mut db = env.open_db().await;
        record_term(&mut db, 5, &TermConfig::default(), 0)
            .await
            .unwrap();
        db.close().await.unwrap();

        let fc = env.open().await;
        assert_eq!(fc.settled_role().await, Role::Fenced);
        assert_eq!(fc.term().await, 5);

        let stream = env.append_entries(&fc, 5);
        stream
            .add_request(add_request(1, 0, &[("a", "1"), ("b", "1")], INVALID_OFFSET))
            .await;
        let err = stream.join().await.unwrap_err();
        assert!(
            matches!(
                err,
                ShardError::TermInvalid {
                    term: 1,
                    current: 5
                }
            ),
            "{err}"
        );
        assert_eq!(fc.settled_role().await, Role::Fenced);
        assert_eq!(fc.term().await, 5);

        let stream = env.append_entries(&fc, 5);
        stream
            .add_request(add_request(5, 0, &[("a", "2"), ("b", "2")], INVALID_OFFSET))
            .await;
        assert_eq!(stream.get_response().await, 0);
        assert_eq!(fc.settled_role().await, Role::Follower);
        fc.close().await;
        assert!(matches!(stream.join().await, Err(ShardError::StreamEnded)));

        let fc = env.open().await;
        let stream = env.append_entries(&fc, 5);
        stream
            .add_request(add_request(6, 0, &[("a", "2"), ("b", "2")], INVALID_OFFSET))
            .await;
        let err = stream.join().await.unwrap_err();
        assert!(
            matches!(
                err,
                ShardError::TermInvalid {
                    term: 6,
                    current: 5
                }
            ),
            "{err}"
        );
        assert_eq!(fc.settled_role().await, Role::Fenced);
        assert_eq!(fc.term().await, 5);
        fc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_follower_disconnect_leader() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        env.eventually(async || is_streaming(&fc).await).await;

        new_term(&fc, 2).await.unwrap();
        assert!(matches!(stream.join().await, Err(ShardError::StreamEnded)));

        let stream = env.append_entries(&fc, 2);
        env.eventually(async || is_streaming(&fc).await).await;
        fc.close().await;
        assert!(matches!(stream.join().await, Err(ShardError::StreamEnded)));
    })
    .await;
}

#[compio::test]
async fn test_follower_dup_entries() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        for (offset, ack) in [(0, 0), (0, 0), (1, 1), (0, 0)] {
            stream
                .add_request(add_request(
                    1,
                    offset,
                    &[("a", "0"), ("b", "1")],
                    INVALID_OFFSET,
                ))
                .await;
            assert_eq!(stream.get_response().await, ack);
        }
        fc.close().await;
        stream.join().await.unwrap_err();
    })
    .await;
}

#[compio::test]
async fn test_follower_controller_append_entries_replaces_stale_stream() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stale = env.append_entries(&fc, 1);
        env.eventually(async || is_streaming(&fc).await).await;

        let reconnected = env.append_entries(&fc, 1);
        assert!(matches!(stale.join().await, Err(ShardError::StreamEnded)));
        reconnected
            .add_request(add_request(1, 0, &[("a", "0")], INVALID_OFFSET))
            .await;
        assert_eq!(reconnected.get_response().await, 0);
        fc.close().await;
        assert!(matches!(
            reconnected.join().await,
            Err(ShardError::StreamEnded)
        ));
    })
    .await;
}

#[compio::test]
async fn test_follower_controller_append_entries_keeps_stream_of_current_term() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 2).await.unwrap();
        let current = env.append_entries(&fc, 2);
        env.eventually(async || is_streaming(&fc).await).await;

        let stale = env.append_entries(&fc, 1);
        let err = stale.join().await.unwrap_err();
        assert!(matches!(err, ShardError::TermInvalid { .. }), "{err}");

        current
            .add_request(add_request(2, 0, &[("a", "0")], INVALID_OFFSET))
            .await;
        assert_eq!(current.get_response().await, 0);
        fc.close().await;
        assert!(matches!(current.join().await, Err(ShardError::StreamEnded)));
    })
    .await;
}

#[compio::test]
async fn test_follower_reject_gap_on_empty_wal() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 5, &[("a", "0")], INVALID_OFFSET))
            .await;
        let err = stream.end().await.unwrap_err();
        assert!(
            matches!(
                err,
                ShardError::EntryOffsetInvalid {
                    offset: 5,
                    last: -1
                }
            ),
            "{err}"
        );
        assert_eq!(
            err.to_string(),
            "entry 5 can not immediately follow -1: invalid argument: invalid next offset in wal"
        );
        assert_eq!(err.status().code(), Code::Unknown);

        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 0, &[("a", "0")], INVALID_OFFSET))
            .await;
        assert_eq!(stream.get_response().await, 0);
        stream
            .add_request(add_request(1, 1, &[("a", "1")], INVALID_OFFSET))
            .await;
        assert_eq!(stream.get_response().await, 1);
        fc.close().await;
        stream.join().await.unwrap_err();
    })
    .await;
}

#[compio::test]
async fn test_follower_cumulative_acks() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        truncate(&fc, 1, 0).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        const ENTRIES: i64 = 10;
        for i in 0..ENTRIES {
            let mut req = add_request(1, i, &[("k", &i.to_string())], INVALID_OFFSET);
            req.cumulative_acks_supported = true;
            stream.add_request(req).await;
        }
        let mut last = -1;
        let mut acks = 0;
        while last < ENTRIES - 1 {
            let offset = stream.get_response().await;
            assert!(offset > last);
            last = offset;
            acks += 1;
        }
        assert_eq!(last, ENTRIES - 1);
        assert!(acks <= ENTRIES);
        fc.close().await;
        stream.join().await.unwrap_err();
    })
    .await;
}

#[compio::test]
async fn test_follower_controller_append_entries_rejects_not_member() {
    simulate(async |env| {
        let fc = env.open().await;
        let stream = env.append_entries(&fc, 1);
        let err = stream.end().await.unwrap_err();
        assert!(matches!(err, ShardError::NotMember), "{err:?}");
        assert_eq!(err.status().code(), Code::Aborted);
        fc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_follower_controller_rejects_truncate_and_snapshot_while_replicating() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        env.eventually(async || is_streaming(&fc).await).await;

        let err = truncate(&fc, 1, 0).await.unwrap_err();
        assert!(matches!(err, ShardError::StreamAlreadyOpen), "{err}");
        let err = env.install_snapshot(&fc, &[]).await;
        assert!(matches!(err, Err(ShardError::StreamAlreadyOpen)), "{err:?}");
        assert!(matches!(
            stream.cancel().await,
            Err(ShardError::StreamEnded)
        ));
        fc.close().await;
    })
    .await;
}

/// A leader that is gone once its last chunk is there gets no answer. The shard has the snapshot, and
/// follows: it takes another one, or a stream.
#[compio::test]
async fn test_follower_controller_install_snapshot_fails_when_response_fails() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let chunks = env.snapshot_chunks(1).await;
        let (caller, (requests, replies), sender) = env.send_snapshot(&chunks);
        sender.await.unwrap();
        drop(caller);

        let err = install(&fc, 1, None, requests, replies).await.unwrap_err();
        let context = "failed to send snapshot response";
        assert!(
            matches!(&err, ShardError::ChangeFailed { context: c, .. } if c == context),
            "{err}"
        );
        assert_eq!(fc.settled_role().await, Role::Follower);
        assert_eq!(fc.applied_offset().await, 99);
        fc.close().await;
    })
    .await;
}

/// The leader says its term in each chunk of a snapshot too. One of another term is refused, and the
/// shard keeps all that it has.
#[compio::test]
async fn test_follower_controller_install_snapshot_refuses_a_chunk_of_another_term() {
    simulate(async |env| {
        for term in [2, INVALID_TERM] {
            let fc = env.open().await;
            new_term(&fc, 1).await.unwrap();
            let mut chunks = env.snapshot_chunks(1).await;
            chunks[0].term = term;
            let (_caller, (requests, replies), _sender) = env.send_snapshot(&chunks);
            let err = install(&fc, 1, None, requests, replies).await.unwrap_err();
            assert!(
                matches!(err, ShardError::TermInvalid { term: t, current: 1 } if t == term),
                "{err}"
            );
            assert_eq!(fc.settled_role().await, Role::Fenced);
            fc.close().await;
        }
    })
    .await;
}
