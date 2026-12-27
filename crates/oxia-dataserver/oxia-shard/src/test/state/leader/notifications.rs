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

//! The tests of the notifications and the sequence updates.

use crate::{NewTermConfig, ShardControl, ShardReader};
use oxia_error::Status as GrpcStatus;
use oxia_proto::io::oxia::proto::v1::{
    GetRequest, GetSequenceUpdatesRequestView, NotificationType, PutRequest,
};
use std::time::Duration;

use oxia_db::tests::{put, puts};

use super::fixtures::{Env, SHARD, simulate};
use super::requests::{become_leader, new_term, read_all, write};
use crate::error::ShardError;
use oxia_db::{DatabaseReader, DbError, Factory, FactoryConfig, INVALID_OFFSET};
use oxia_error::Code;
use oxia_error::ProtocolError;
use oxia_proto::io::oxia::proto::v1::NotificationsRequestView;
use std::rc::Rc;
use tokio::sync::mpsc;

#[compio::test]
async fn test_leader_controller_notifications() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let (subscription, batches) = env.subscribe(&lc, Some(INVALID_OFFSET));
        env.eventually(async || batches.borrow().len() == 1).await;
        let confirmation = batches.borrow()[0].clone();
        assert_eq!(confirmation.offset, INVALID_OFFSET);
        assert!(confirmation.notifications.is_empty());

        write(&lc, "a").await.unwrap();
        env.eventually(async || batches.borrow().len() == 2).await;
        let batch = batches.borrow()[1].clone();
        assert_eq!(batch.offset, 0);
        assert_eq!(batch.notifications.len(), 1);
        assert_eq!(batch.notifications[0].key.as_deref(), Some(&b"a"[..]));
        let notification = batch.notifications[0].value.as_option().unwrap();
        assert_eq!(notification.r#type, NotificationType::KEY_CREATED);
        assert_eq!(notification.version_id, Some(0));

        oxia_rt::sleep(Duration::from_secs(1)).await;
        assert!(!subscription.is_finished());
        drop(subscription);
        lc.close().await;
    })
    .await;
}

/// Two puts of a new key in one write, such as a put that a client sends again
/// in the same batch, reach a subscriber as one notification: KEY_MODIFIED at
/// the second version, as in Go, since the type is the one of the version
/// notified. Not in the Go tests.
#[compio::test]
async fn test_leader_controller_notifies_two_puts_of_a_new_key_once() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let (subscription, batches) = env.subscribe(&lc, Some(INVALID_OFFSET));
        env.eventually(async || batches.borrow().len() == 1).await;

        let response = lc
            .write_and_wait(puts(vec![put("k", "0"), put("k", "1")]))
            .await
            .unwrap();
        env.eventually(async || batches.borrow().len() == 2).await;
        let batch = batches.borrow()[1].clone();
        assert_eq!(batch.offset, 0);
        assert_eq!(batch.notifications.len(), 1);
        assert_eq!(batch.notifications[0].key.as_deref(), Some(&b"k"[..]));
        let notification = batch.notifications[0].value.as_option().unwrap();
        assert_eq!(notification.r#type, NotificationType::KEY_MODIFIED);
        let version_id = response.puts[1].version.version_id;
        assert_eq!(notification.version_id, Some(version_id));

        drop(subscription);
        lc.close().await;
    })
    .await;
}

/// A read ends while a subscription goes on, which the next write notifies.
/// Not in the Go tests.
#[compio::test]
async fn test_leader_controller_read_ends_while_a_subscription_goes_on() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let (subscription, batches) = env.subscribe(&lc, Some(INVALID_OFFSET));
        env.eventually(async || batches.borrow().len() == 1).await;

        let get = GetRequest {
            key: "a".into(),
            ..GetRequest::default()
        };
        assert_eq!(read_all(&lc, vec![get]).await.unwrap().len(), 1);
        write(&lc, "a").await.unwrap();
        env.eventually(async || batches.borrow().len() == 2).await;
        assert_eq!(batches.borrow()[1].offset, 0);

        drop(subscription);
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_notifications_resume_echoes_requested_offset() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        for key in ["a", "b", "c"] {
            write(&lc, key).await.unwrap();
        }
        let (_subscription, batches) = env.subscribe(&lc, Some(1));
        env.eventually(async || batches.borrow().len() == 2).await;
        let batches = batches.borrow().clone();
        assert_eq!(batches[0].offset, 1);
        assert!(batches[0].notifications.is_empty());
        assert_eq!(batches[1].offset, 2);
        assert_eq!(batches[1].notifications.len(), 1);
        assert_eq!(batches[1].notifications[0].key.as_deref(), Some(&b"c"[..]));
        lc.close().await;
    })
    .await;
}

/// The batches that are there already come one by one, whatever the database reads at once.
#[compio::test]
async fn a_subscriber_gets_each_of_the_batches_before_it() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        for key in ["a", "b", "c"] {
            write(&lc, key).await.unwrap();
        }
        let (_subscription, batches) = env.subscribe(&lc, Some(INVALID_OFFSET));
        env.eventually(async || batches.borrow().len() == 4).await;
        let offsets: Vec<_> = batches.borrow().iter().map(|batch| batch.offset).collect();
        assert_eq!(offsets, [INVALID_OFFSET, 0, 1, 2]);
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_notifications_resume_before_the_first_batch() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let (subscription, batches) = env.subscribe(&lc, Some(-5));
        env.eventually(async || batches.borrow().len() == 1).await;
        assert_eq!(batches.borrow()[0].offset, -5);
        assert!(batches.borrow()[0].notifications.is_empty());
        oxia_rt::sleep(Duration::from_secs(1)).await;
        assert_eq!(batches.borrow().len(), 1);

        write(&lc, "a").await.unwrap();
        env.eventually(async || batches.borrow().len() == 2).await;
        let batches = batches.borrow().clone();
        assert_eq!(batches[1].offset, 0);
        assert_eq!(batches[1].notifications[0].key.as_deref(), Some(&b"a"[..]));
        drop(subscription);
        lc.close().await;
    })
    .await;
}

/// A subscription after the last offset wraps to the first one, as Go's
/// int64 addition: it gets every batch.
#[compio::test]
async fn test_leader_controller_notifications_after_the_last_offset_wrap() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        write(&lc, "a").await.unwrap();
        let (subscription, batches) = env.subscribe(&lc, Some(i64::MAX));
        env.eventually(async || batches.borrow().len() == 2).await;
        let batches = batches.borrow().clone();
        assert_eq!(batches[0].offset, i64::MAX);
        assert_eq!(batches[1].offset, 0);
        drop(subscription);
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_notifications_resume_after_trimmed() {
    simulate(async |env| {
        let config = FactoryConfig {
            cache_size_mb: 1,
            notifications_retention: Duration::from_millis(300),
            ..FactoryConfig::default()
        };
        let databases = Factory::new(env.fs.clone(), config);
        let env = Env {
            databases: Rc::new(databases),
            ..env
        };
        let lc = env.leader(1).await;
        for key in ["a", "b", "c"] {
            write(&lc, key).await.unwrap();
        }
        env.eventually(async || lc.db().await.unwrap().trimmed_notifications_offset() == 2)
            .await;

        let (subscription, batches) = env.subscribe(&lc, Some(0));
        env.eventually(async || batches.borrow().len() == 1).await;
        assert_eq!(batches.borrow()[0].offset, 2);
        assert!(batches.borrow()[0].notifications.is_empty());

        // Dispatch then resumes after the deleted batches
        write(&lc, "d").await.unwrap();
        env.eventually(async || batches.borrow().len() == 2).await;
        let batches = batches.borrow().clone();
        assert_eq!(batches[1].offset, 3);
        assert_eq!(batches[1].notifications[0].key.as_deref(), Some(&b"d"[..]));
        drop(subscription);
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_notifications_close_leader() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let (subscription, batches) = env.subscribe(&lc, Some(INVALID_OFFSET));
        oxia_rt::sleep(Duration::from_secs(1)).await;
        assert_eq!(batches.borrow().len(), 1);
        assert!(!subscription.is_finished());

        lc.close().await;
        let err = subscription.join(&env).await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
        assert_eq!(
            ProtocolError::from_status(&GrpcStatus::from(err)),
            Some(ProtocolError::ResourceUnavailable)
        );
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_notifications_end_with_the_database() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let mut notifications = lc.notifications(None).await.unwrap();
        notifications.next().await.unwrap();
        lc.close().await;
        let err = notifications.next().await.unwrap_err();
        assert!(matches!(err, ShardError::Closed), "{err}");
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_notifications_end_as_a_term_disables_them() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let mut notifications = lc.notifications(None).await.unwrap();
        notifications.next().await.unwrap();
        let config = NewTermConfig::default();
        lc.new_term(Some(2), Some(config)).await.unwrap();
        let err = notifications.next().await.unwrap_err();
        let disabled = matches!(
            err,
            ShardError::DatabaseFailed(DbError::NotificationsDisabled)
        );
        assert!(disabled, "{err}");
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_notifications_new_term() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let (subscription, batches) = env.subscribe(&lc, Some(INVALID_OFFSET));
        env.eventually(async || batches.borrow().len() == 1).await;
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[]).await.unwrap();
        oxia_rt::sleep(Duration::from_secs(1)).await;
        assert!(!subscription.is_finished());

        write(&lc, "a").await.unwrap();
        env.eventually(async || batches.borrow().len() == 2).await;
        assert_eq!(
            batches.borrow()[1].notifications[0].key.as_deref(),
            Some(&b"a"[..])
        );
        drop(subscription);
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_notifications_when_not_ready() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        let (subscription, _) = env.subscribe(&lc, Some(INVALID_OFFSET));
        let err = subscription.join(&env).await.unwrap_err();
        assert!(matches!(err, ShardError::NotLeader { .. }), "{err}");
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_notifications_disabled() {
    simulate(async |env| {
        let lc = env.open().await;
        let config = NewTermConfig::default();
        lc.new_term(Some(1), Some(config)).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();
        let (subscription, _) = env.subscribe(&lc, Some(INVALID_OFFSET));
        let err = subscription.join(&env).await.unwrap_err();
        assert!(matches!(err, ShardError::NotificationsNotEnabled), "{err}");
        let status = GrpcStatus::from(err);
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(ProtocolError::NotificationsNotEnabled)
        );
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_get_notifications_starts_at_the_commit_offset() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        for key in ["a", "b"] {
            write(&lc, key).await.unwrap();
        }
        let (_subscription, batches) = env.subscribe(&lc, None);
        env.eventually(async || !batches.borrow().is_empty()).await;
        assert_eq!(batches.borrow()[0].offset, 1);
        write(&lc, "c").await.unwrap();
        env.eventually(async || batches.borrow().len() == 2).await;
        assert_eq!(batches.borrow()[1].offset, 2);
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_get_notifications_fails_when_the_confirmation_fails() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let request = NotificationsRequestView {
            shard: SHARD,
            ..NotificationsRequestView::default()
        };
        let err = lc
            .get_notifications(&request, async |_, _: &[u8]| {
                Err(ShardError::DatabaseFailed(
                    DbError::UnsupportedControlRequest,
                ))
            })
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                ShardError::DatabaseFailed(DbError::UnsupportedControlRequest)
            ),
            "{err}"
        );
        lc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_get_sequence_updates() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        lc.write_and_wait(puts(vec![sequential(1), sequential(2), sequential(3)]))
            .await
            .unwrap();

        let request = GetSequenceUpdatesRequestView {
            shard: SHARD,
            key: b"a",
            ..GetSequenceUpdatesRequestView::default()
        };
        let (sender, mut keys) = mpsc::unbounded_channel();
        let updates = lc.get_sequence_updates(&request, async |key: &[u8]| {
            sender.send(key.to_vec()).unwrap();
            Ok(())
        });
        let writes = async {
            let last = keys.recv().await.unwrap();
            assert_eq!(last, format!("a-{:020}", 6).into_bytes());
            lc.write_and_wait(puts(vec![sequential(5)])).await.unwrap();
            let last = keys.recv().await.unwrap();
            assert_eq!(last, format!("a-{:020}", 11).into_bytes());
            // Which ends the updates, without an error
            lc.close().await;
        };
        let (updated, ()) = tokio::join!(updates, writes);
        updated.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_leader_controller_get_sequence_updates_not_leader() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        let request = GetSequenceUpdatesRequestView {
            shard: SHARD,
            key: b"a",
            ..GetSequenceUpdatesRequestView::default()
        };
        let updates = lc.get_sequence_updates(&request, async |_: &[u8]| Ok(()));
        let err = updates.await.unwrap_err();
        assert!(matches!(err, ShardError::NotLeader { .. }), "{err}");
        lc.close().await;
    })
    .await;
}

fn sequential(delta: u64) -> PutRequest {
    PutRequest {
        sequence_key_delta: vec![delta],
        partition_key: Some("x".into()),
        ..put("a", [0])
    }
}

/// The updates of a sequence end with the reads of the leader, also those that nobody waited for.
#[compio::test]
async fn the_updates_of_a_sequence_end_with_the_leader() {
    simulate(async |env| {
        let lc = env.leader(1).await;
        let mut updates = lc.sequence_updates(b"a").await.unwrap();
        lc.write_and_wait(puts(vec![sequential(1)])).await.unwrap();
        lc.close().await;
        assert!(updates.next().await.is_none());
    })
    .await;
}
