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

use oxia_common::rpc::grpc::Code;
use oxia_proto::replication::ServingStatus;

use super::super::error::FollowerError;
use super::fixtures::*;
use crate::db::{INVALID_TERM, TermOptions};
use crate::wal::INVALID_OFFSET;

#[test]
fn test_follower_duplicate_entry_ack_after_reconnect() {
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
            Err(FollowerError::Canceled)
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
            Err(FollowerError::Canceled)
        ));
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_duplicate_entry_ack_concurrent_appends() {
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
            Err(FollowerError::Canceled)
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
            Err(FollowerError::Canceled)
        ));
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_reject_entries_with_different_term() {
    simulate(async |env| {
        let db = env.open_db().await;
        db.update_term(5, &TermOptions::default(), 0).await.unwrap();
        db.close().await.unwrap();

        let fc = env.open().await;
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 5);

        let stream = env.append_entries(&fc, INVALID_TERM);
        stream
            .add_request(add_request(1, 0, &[("a", "1"), ("b", "1")], INVALID_OFFSET))
            .await;
        let err = stream.join().await.unwrap_err();
        assert!(
            matches!(
                err,
                FollowerError::InvalidTerm {
                    term: 1,
                    current: 5
                }
            ),
            "{err}"
        );
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 5);

        let stream = env.append_entries(&fc, INVALID_TERM);
        stream
            .add_request(add_request(5, 0, &[("a", "2"), ("b", "2")], INVALID_OFFSET))
            .await;
        assert_eq!(stream.get_response().await, 0);
        assert_eq!(fc.status(), ServingStatus::FOLLOWER);
        fc.close().await.unwrap();
        assert!(matches!(stream.join().await, Err(FollowerError::Canceled)));

        let fc = env.open().await;
        let stream = env.append_entries(&fc, INVALID_TERM);
        stream
            .add_request(add_request(6, 0, &[("a", "2"), ("b", "2")], INVALID_OFFSET))
            .await;
        let err = stream.join().await.unwrap_err();
        assert!(
            matches!(
                err,
                FollowerError::InvalidTerm {
                    term: 6,
                    current: 5
                }
            ),
            "{err}"
        );
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 5);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_disconnect_leader() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        env.eventually(|| fc.log_synchronizer_is_valid()).await;

        new_term(&fc, 2).await.unwrap();
        assert!(matches!(stream.join().await, Err(FollowerError::Canceled)));

        let stream = env.append_entries(&fc, 2);
        env.eventually(|| fc.log_synchronizer_is_valid()).await;
        fc.close().await.unwrap();
        assert!(matches!(stream.join().await, Err(FollowerError::Canceled)));
    });
}

#[test]
fn test_follower_dup_entries() {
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
        fc.close().await.unwrap();
        stream.join().await.unwrap_err();
    });
}

#[test]
fn test_follower_controller_append_entries_replaces_stale_stream() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stale = env.append_entries(&fc, 1);
        env.eventually(|| fc.log_synchronizer_is_valid()).await;

        let reconnected = env.append_entries(&fc, 1);
        assert!(matches!(stale.join().await, Err(FollowerError::Canceled)));
        reconnected
            .add_request(add_request(1, 0, &[("a", "0")], INVALID_OFFSET))
            .await;
        assert_eq!(reconnected.get_response().await, 0);
        fc.close().await.unwrap();
        assert!(matches!(
            reconnected.join().await,
            Err(FollowerError::Canceled)
        ));
    });
}

#[test]
fn test_follower_controller_append_entries_keeps_stream_of_current_term() {
    for stream_term in [1, INVALID_TERM] {
        simulate(async move |env| {
            let fc = env.open().await;
            new_term(&fc, 2).await.unwrap();
            let current = env.append_entries(&fc, 2);
            env.eventually(|| fc.log_synchronizer_is_valid()).await;

            let stale = env.append_entries(&fc, stream_term);
            let err = stale.join().await.unwrap_err();
            if stream_term == 1 {
                assert!(matches!(err, FollowerError::InvalidTerm { .. }), "{err}");
            } else {
                assert!(matches!(err, FollowerError::Replicating), "{err}");
            }

            current
                .add_request(add_request(2, 0, &[("a", "0")], INVALID_OFFSET))
                .await;
            assert_eq!(current.get_response().await, 0);
            fc.close().await.unwrap();
            assert!(matches!(current.join().await, Err(FollowerError::Canceled)));
        });
    }
}

#[test]
fn test_follower_reject_gap_on_empty_wal() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 5, &[("a", "0")], INVALID_OFFSET))
            .await;
        let (err, status) = stream.end_with_status().await;
        let err = err.unwrap_err();
        assert!(
            matches!(
                err,
                FollowerError::InvalidNextOffset {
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
        assert_eq!(status.code(), Code::Unknown);

        let stream = env.append_entries(&fc, 1);
        stream
            .add_request(add_request(1, 0, &[("a", "0")], INVALID_OFFSET))
            .await;
        assert_eq!(stream.get_response().await, 0);
        stream
            .add_request(add_request(1, 1, &[("a", "1")], INVALID_OFFSET))
            .await;
        assert_eq!(stream.get_response().await, 1);
        fc.close().await.unwrap();
        stream.join().await.unwrap_err();
    });
}

#[test]
fn test_follower_cumulative_acks() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        truncate(&fc, 1, 1, 0).await.unwrap();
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
        fc.close().await.unwrap();
        stream.join().await.unwrap_err();
    });
}

#[test]
fn test_follower_controller_append_entries_rejects_not_member() {
    simulate(async |env| {
        let fc = env.open().await;
        let stream = env.append_entries(&fc, 1);
        let (err, status) = stream.end_with_status().await;
        assert!(matches!(err, Err(FollowerError::NotMember)), "{err:?}");
        assert_eq!(status.code(), Code::Aborted);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_rejects_truncate_and_snapshot_while_replicating() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let stream = env.append_entries(&fc, 1);
        env.eventually(|| fc.log_synchronizer_is_valid()).await;

        let err = truncate(&fc, 1, 1, 0).await.unwrap_err();
        assert!(matches!(err, FollowerError::Replicating), "{err}");
        let (err, _) = env.install_snapshot_with_status(&fc, &[]).await;
        assert!(matches!(err, Err(FollowerError::Replicating)), "{err:?}");
        assert!(matches!(
            stream.cancel().await,
            Err(FollowerError::Canceled)
        ));
        fc.close().await.unwrap();
    });
}
