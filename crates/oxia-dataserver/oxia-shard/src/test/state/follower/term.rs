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

use crate::{NewTermConfig, Role};
use oxia_rt::spawn;

use buffa::EnumValue;
use oxia_key::compare::Encoder;
use oxia_proto::replication::Feature;

use super::fixtures::*;
use crate::error::ShardError;
use oxia_db::kvstore::tests::Op;
use oxia_db::tests::put_raw;
use oxia_db::{DatabaseReader, INVALID_OFFSET, INVALID_TERM};

#[compio::test]
async fn test_follower_new_term() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        assert_eq!(fc.settled_role().await, Role::Fenced);
        assert_eq!(fc.term().await, 1);

        let err = new_term(&fc, 0).await.unwrap_err();
        assert!(
            matches!(
                err,
                ShardError::TermInvalid {
                    term: 0,
                    current: 1
                }
            ),
            "{err}"
        );
        assert_eq!(err.to_string(), "oxia: invalid term");
        assert_eq!(fc.settled_role().await, Role::Fenced);
        assert_eq!(fc.term().await, 1);

        new_term(&fc, 1).await.unwrap();
        assert_eq!(fc.settled_role().await, Role::Fenced);
        assert_eq!(fc.term().await, 1);

        new_term(&fc, 3).await.unwrap();
        assert_eq!(fc.settled_role().await, Role::Fenced);
        assert_eq!(fc.term().await, 3);
        fc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_follower_new_term_returns_the_head_of_the_log() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        append(&fc, 1, 0..3).await;
        let res = new_term(&fc, 2).await.unwrap();
        assert_eq!(head(&res), (1, 2));
        assert_eq!(res.commit_offset, INVALID_OFFSET);
        fc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_follower_persistent_term() {
    simulate(async |env| {
        let fc = env.open().await;
        assert_eq!(fc.settled_role().await, Role::NotMember);
        assert_eq!(fc.term().await, INVALID_TERM);
        let fence_res = new_term(&fc, 4).await.unwrap();
        assert_eq!(head(&fence_res), (INVALID_TERM, INVALID_OFFSET));
        assert_eq!(fc.settled_role().await, Role::Fenced);
        assert_eq!(fc.term().await, 4);
        fc.close().await;

        let fc = env.open().await;
        assert_eq!(fc.settled_role().await, Role::Fenced);
        assert_eq!(fc.term().await, 4);
        fc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_follower_new_term_rejects_unsupported_feature() {
    simulate(async |env| {
        let fc = env.open().await;
        let config = |feature: EnumValue<Feature>| NewTermConfig {
            notifications_enabled: true,
            features: vec![feature],
            ..NewTermConfig::default()
        };
        let err = new_term_with(&fc, 1, &config(EnumValue::from(999)))
            .await
            .unwrap_err();
        assert!(
            matches!(err, ShardError::TermFeaturesUnsupported { term: 1, .. }),
            "{err}"
        );
        assert_eq!(
            err.to_string(),
            "term 1 pins features [Unknown(999)] not supported by this binary: oxia: unsupported \
             features"
        );
        assert_eq!(fc.settled_role().await, Role::NotMember);

        let res = new_term_with(&fc, 1, &config(Feature::FEATURE_DB_CHECKSUM.into()))
            .await
            .unwrap();
        assert!(res.features_enabled.is_empty());
        assert_eq!(fc.settled_role().await, Role::Fenced);
        assert_eq!(fc.term().await, 1);
        fc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_follower_controller_new_term_converts_database_to_term_key_sorting() {
    on_disk("follower-converts", async |env| {
        let fc = env.open().await;
        assert_eq!(fc.settled_role().await, Role::NotMember);
        assert_eq!(fc.db().await.unwrap().key_sorting(), Encoder::Hierarchical);

        new_term_with(&fc, 1, &natural()).await.unwrap();
        assert_eq!(fc.settled_role().await, Role::Fenced);
        assert_eq!(fc.db().await.unwrap().key_sorting(), Encoder::Natural);

        env.fs.fail_when(|op, _| op == Op::Lock);
        new_term(&fc, 2).await.unwrap();
        new_term_with(&fc, 3, &natural()).await.unwrap();
        env.fs.heal();
        fc.close().await;

        let fc = env.open().await;
        assert_eq!(fc.term().await, 3);
        assert_eq!(fc.db().await.unwrap().key_sorting(), Encoder::Natural);
        fc.close().await;
    })
    .await;
}

#[compio::test]
async fn test_follower_controller_new_term_recovers_from_failed_conversion() {
    for case in ["flush", "open"] {
        on_disk("follower-failed-conversion", async |env| {
            let dir = env.databases.dir(NAMESPACE, SHARD);
            let fc = env.open().await;
            if case == "flush" {
                // A record for the close to flush
                put_raw(&fc.db().await.unwrap(), b"a", b"").await;
                env.fs.fail_when(move |op, path| {
                    op == Op::Create
                        && path.parent() == Some(&dir)
                        && path.extension().is_some_and(|ext| ext == "sst")
                });
            } else {
                env.fs
                    .fail_when(move |op, path| op == Op::Lock && path.parent() != Some(&dir));
            }

            let err = new_term_with(&fc, 2, &natural()).await.unwrap_err();
            assert!(matches!(err, ShardError::ChangeFailed { .. }), "{err}");
            assert!(
                err.to_string().starts_with("database conversion failed: ")
                    && err.to_string().contains("injected"),
                "{case}: {err}"
            );
            assert_eq!(fc.settled_role().await, Role::NotMember, "{case}");
            assert_eq!(fc.db().await.unwrap().key_sorting(), Encoder::Hierarchical);

            env.fs.heal();
            new_term_with(&fc, 2, &natural()).await.unwrap();
            assert_eq!(fc.db().await.unwrap().key_sorting(), Encoder::Natural);
            fc.close().await;
        })
        .await;
    }
}

#[compio::test]
async fn test_follower_controller_new_term_fails_to_recover_database() {
    for delete_shard in [false, true] {
        on_disk("follower-no-recovery", async |env| {
            let fc = env.open().await;

            env.fs.fail_when(|op, _| op == Op::Lock);
            let err = new_term_with(&fc, 1, &natural()).await.unwrap_err();
            assert!(matches!(err, ShardError::ChangeFailed { .. }), "{err}");
            assert!(err.to_string().contains("injected (Lock)"), "{err}");
            assert!(matches!(get_status(&fc).await, Err(ShardError::NotMember)));

            env.fs.heal();
            if delete_shard {
                delete(&fc, 1).await.unwrap();
            } else {
                fc.close().await;
            }
        })
        .await;
    }
}

#[compio::test]
async fn test_follower_controller_new_term_rejects_term_fenced_while_waiting_for_the_lock() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        // The second waits for the first, whose term comes after its own
        let (first, second) = {
            let (first, second) = (fc.clone(), fc.clone());
            let first = spawn(async move { new_term(&first, 3).await });
            let second = spawn(async move { new_term(&second, 2).await });
            (first, second)
        };
        first.await.unwrap().unwrap();
        let err = second.await.unwrap().unwrap_err();
        assert!(
            matches!(
                err,
                ShardError::TermInvalid {
                    term: 2,
                    current: 3
                }
            ),
            "{err}"
        );
        fc.close().await;
    })
    .await;
}
