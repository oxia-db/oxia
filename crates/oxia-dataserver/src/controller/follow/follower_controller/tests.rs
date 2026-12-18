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
use std::time::Duration;

use buffa::{Message, MessageView};
use oxia_proto::io::oxia::proto::v1::WriteResponse;
use oxia_proto::replication::{
    DeleteShardRequest, GetStatusRequest, LogEntry, LogEntryView, NewTermOptions, NewTermRequest,
    TruncateRequest,
};
use oxia_runtime::Simulation;
use roble::sim::SimFs;

use super::*;
use crate::controller::statemachine::apply_log_entry;
use crate::controller::statemachine::tests::write_entry;
use crate::db::NoOpCallback;
use crate::db::kvstore::{Factory, FactoryOptions, StoreEnv};
use crate::db::tests::{put, puts};

const NAMESPACE: &str = "default";
const SHARD: i64 = 0;

#[test]
fn test_follower_restore_commit_offset() {
    simulate(async |env| {
        let db = env.open_db().await;
        let entry = write_entry(9, puts(vec![put("xx", "")]));
        apply(&db, &entry).await;
        db.update_term(6, &TermOptions::default(), 0).await.unwrap();
        db.close().await.unwrap();

        let fc = env.open().await;
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 6);
        assert_eq!(fc.commit_offset(), 9);
        assert_eq!(get_status(&fc).unwrap().head_offset, 9);
        let res = new_term(&fc, 7).await.unwrap();
        assert_eq!(head(&res), (INVALID_TERM, 9));
        assert_eq!(res.commit_offset, Some(9));
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_new_term() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 1);

        let err = new_term(&fc, 0).await.unwrap_err();
        assert!(
            matches!(
                err,
                FollowerError::InvalidTerm {
                    term: 0,
                    current: 1
                }
            ),
            "{err}"
        );
        assert_eq!(err.to_string(), "oxia: invalid term");
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 1);

        new_term(&fc, 1).await.unwrap();
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 1);

        new_term(&fc, 3).await.unwrap();
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 3);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_new_term_returns_the_head_of_the_log() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        append(&fc, 1, 0..3).await;
        let res = new_term(&fc, 2).await.unwrap();
        assert_eq!(head(&res), (1, 2));
        assert_eq!(res.commit_offset, Some(INVALID_OFFSET));
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_truncate_after_restart() {
    simulate(async |env| {
        let fc = env.open().await;
        let err = truncate(&fc, 1, 0, 0).await.unwrap_err();
        assert!(
            matches!(
                err,
                FollowerError::InvalidStatus {
                    status: ServingStatus::NOT_MEMBER
                }
            ),
            "{err}"
        );
        assert_eq!(err.to_string(), "oxia: invalid status");
        assert_eq!(fc.status(), ServingStatus::NOT_MEMBER);
        new_term(&fc, 2).await.unwrap();
        fc.close().await.unwrap();

        let fc = env.open().await;
        assert_eq!(fc.status(), ServingStatus::FENCED);
        let tr = truncate(&fc, 2, -1, -1).await.unwrap();
        assert_eq!((tr.head_entry_id.term, tr.head_entry_id.offset), (2, -1));
        assert_eq!(fc.status(), ServingStatus::FOLLOWER);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_persistent_term() {
    simulate(async |env| {
        let fc = env.open().await;
        assert_eq!(fc.status(), ServingStatus::NOT_MEMBER);
        assert_eq!(fc.term(), INVALID_TERM);
        let fence_res = new_term(&fc, 4).await.unwrap();
        assert_eq!(head(&fence_res), (INVALID_TERM, INVALID_OFFSET));
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 4);
        fc.close().await.unwrap();

        let fc = env.open().await;
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 4);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_reject_truncate_invalid_term() {
    simulate(async |env| {
        let fc = env.open().await;
        assert_eq!(fc.status(), ServingStatus::NOT_MEMBER);
        let fence_res = new_term(&fc, 5).await.unwrap();
        assert_eq!(head(&fence_res), (INVALID_TERM, INVALID_OFFSET));
        for term in [4, 6] {
            let err = truncate(&fc, term, 1, 0).await.unwrap_err();
            assert!(matches!(err, FollowerError::InvalidTerm { .. }), "{err}");
            assert_eq!(fc.status(), ServingStatus::FENCED);
            assert_eq!(fc.term(), 5);
        }
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_delete_shard() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        append(&fc, 1, 0..1).await;

        delete(&fc, 1).await.unwrap();
        fc.close().await.unwrap();

        let fc = env.open().await;
        assert_eq!(fc.status(), ServingStatus::NOT_MEMBER);
        assert_eq!(fc.wal.last_offset(), INVALID_OFFSET);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_delete_shard_wrong_term() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 2).await.unwrap();
        let err = delete(&fc, 1).await.unwrap_err();
        assert!(
            matches!(
                err,
                FollowerError::InvalidTerm {
                    term: 1,
                    current: 2
                }
            ),
            "{err}"
        );
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_closed() {
    simulate(async |env| {
        let fc = env.open().await;
        assert_eq!(fc.term(), INVALID_TERM);
        assert_eq!(fc.status(), ServingStatus::NOT_MEMBER);
        assert!(format!("{fc:?}").starts_with("FollowerController {"));
        fc.close().await.unwrap();

        let err = new_term(&fc, 2).await.unwrap_err();
        assert!(matches!(err, FollowerError::Closed), "{err}");
        assert_eq!(err.to_string(), "oxia: resource conflict");
        let err = truncate(&fc, 2, 2, 1).await.unwrap_err();
        assert!(matches!(err, FollowerError::Closed), "{err}");
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_get_status() {
    simulate(async |env| {
        env.write_db(1, 0..2).await;
        let fc = env.open().await;
        new_term(&fc, 2).await.unwrap();
        append(&fc, 2, 0..3).await;
        truncate(&fc, 2, 2, 2).await.unwrap();
        let res = get_status(&fc).unwrap();
        assert_eq!(
            res,
            GetStatusResponse {
                term: 2,
                status: ServingStatus::FOLLOWER.into(),
                head_offset: 2,
                commit_offset: 1,
                ..GetStatusResponse::default()
            }
        );
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_new_term_rejects_unsupported_feature() {
    simulate(async |env| {
        let fc = env.open().await;
        let request = |feature: EnumValue<Feature>| NewTermRequest {
            term: 1,
            options: NewTermOptions {
                enable_notifications: true,
                features: vec![feature],
                ..NewTermOptions::default()
            }
            .into(),
            ..NewTermRequest::default()
        };
        let err = new_term_with(&fc, &request(EnumValue::from(999)))
            .await
            .unwrap_err();
        assert!(
            matches!(err, FollowerError::UnsupportedFeatures { term: 1, .. }),
            "{err}"
        );
        assert_eq!(
            err.to_string(),
            "term 1 pins features [Unknown(999)] not supported by this binary: oxia: unsupported \
             features"
        );
        assert_eq!(fc.status(), ServingStatus::NOT_MEMBER);

        let res = new_term_with(&fc, &request(Feature::FEATURE_DB_CHECKSUM.into()))
            .await
            .unwrap();
        assert!(res.features_enabled.is_empty());
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.term(), 1);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_invalid_namespace_does_not_escape_data_dir() {
    simulate(async |env| {
        let err = FollowerController::new(
            &env.kv,
            &env.wal,
            env.runtime.clone(),
            "../escaped-ns",
            7,
            None,
        )
        .await
        .unwrap_err();
        assert!(
            err.to_string().contains("invalid path traversal sequence"),
            "{err}"
        );
        assert!(
            env.fs
                .durable(Path::new("escaped-ns/shard-7/oxia-key-encoding-format"))
                .is_none()
        );
    });
}

#[test]
fn test_follower_closes_database_on_wal_failure() {
    for with_records in [false, true] {
        for n in 1..=60 {
            simulate(async |env| {
                if with_records {
                    env.follower_with_records().await.close().await.unwrap();
                } else {
                    env.open().await.close().await.unwrap();
                }
                env.fs.fail_at(n);
                let opened = FollowerController::new(
                    &env.kv,
                    &env.wal,
                    env.runtime.clone(),
                    NAMESPACE,
                    SHARD,
                    None,
                )
                .await;
                env.fs.stop_failing();
                match opened {
                    Ok(fc) => fc.close().await.unwrap(),
                    Err(_) => env.open().await.close().await.unwrap(),
                }
            });
        }
    }
}

#[test]
fn test_follower_controller_new_follower_controller_opens_database_with_term_key_sorting() {
    for (key_sorting, encoder) in [
        (KeySortingType::NATURAL, Encoder::Natural),
        (KeySortingType::HIERARCHICAL, Encoder::Hierarchical),
        (KeySortingType::UNKNOWN, Encoder::Hierarchical),
    ] {
        simulate(async |env| {
            let options = NewTermOptions {
                key_sorting: key_sorting.into(),
                ..NewTermOptions::default()
            };
            let bytes = options.encode_to_vec();
            let view = NewTermOptionsView::decode_view(&bytes).unwrap();
            let fc = FollowerController::new(
                &env.kv,
                &env.wal,
                env.runtime.clone(),
                NAMESPACE,
                SHARD,
                Some(&view),
            )
            .await
            .unwrap();
            assert_eq!(fc.db().unwrap().encoder(), encoder);
            fc.close().await.unwrap();
        });
    }
}

#[test]
fn test_follower_controller_new_follower_controller_fails_on_corrupt_state() {
    for key in [&b"__oxia/term"[..], b"__oxia/commit-offset"] {
        simulate(async |env| {
            let kv = env.kv.new_kv(NAMESPACE, SHARD, None).await.unwrap();
            let mut batch = kv.write_batch();
            batch.put(key, &[0xff, 0xff]).unwrap();
            batch.commit().await.unwrap();
            kv.close().await.unwrap();

            let err = FollowerController::new(
                &env.kv,
                &env.wal,
                env.runtime.clone(),
                NAMESPACE,
                SHARD,
                None,
            )
            .await
            .unwrap_err();
            assert!(matches!(err, FollowerError::Db(_)), "{err}");

            let kv = env.kv.new_kv(NAMESPACE, SHARD, None).await.unwrap();
            kv.close().await.unwrap();
        });
    }
}

#[test]
fn test_follower_controller_flush_database_fails_while_busy() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let provider = DbProvider {
            commit_offset: Rc::clone(&fc.commit_offset),
            controller: Rc::new(OnceCell::from(Rc::downgrade(&fc))),
        };
        {
            let _lock = fc.rw_mutex.write().await;
            let err = provider.flush_database().await.unwrap_err();
            assert_eq!(
                err.to_string(),
                "the follower is busy: oxia: resource conflict"
            );
        }
        provider.flush_database().await.unwrap();
        assert_eq!(provider.commit_offset(), INVALID_OFFSET);
        fc.close().await.unwrap();
        provider.flush_database().await.unwrap_err();
        drop(fc);
        provider.flush_database().await.unwrap();
    });
}

#[test]
fn test_follower_controller_rejects_requests_once_closed() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        fc.close().await.unwrap();

        assert!(matches!(get_status(&fc), Err(FollowerError::Closed)));
        assert!(matches!(delete(&fc, 1).await, Err(FollowerError::Closed)));
    });
}

#[test]
fn test_follower_controller_rejects_requests_closed_while_waiting_for_the_lock() {
    for call in 0..2 {
        simulate(async |env| {
            let fc = env.open().await;
            new_term(&fc, 1).await.unwrap();
            let lock = fc.rw_mutex.read().await;
            let result = {
                let fc = Rc::clone(&fc);
                env.runtime.spawn(async move {
                    match call {
                        0 => new_term(&fc, 2).await.map(|_| ()),
                        _ => truncate(&fc, 1, 1, 0).await.map(|_| ()),
                    }
                })
            };
            env.runtime.sleep(Duration::from_millis(1)).await;
            let close = {
                let fc = Rc::clone(&fc);
                env.runtime.spawn(async move { fc.close().await })
            };
            env.eventually(|| fc.closed.get()).await;
            drop(lock);
            assert!(matches!(result.await, Err(FollowerError::Closed)));
            close.await.unwrap();
        });
    }
}

#[test]
fn test_follower_controller_new_term_fails_when_term_update_or_wal_sync_fails() {
    let mut contexts = Vec::new();
    let cases = [false, true].map(|reopened| (1..=40).map(move |n| (reopened, n)));
    for (reopened, n) in cases.into_iter().flatten() {
        let failed = simulate(async |env| {
            let fc = if reopened {
                env.follower_with_records().await.close().await.unwrap();
                env.open().await
            } else {
                let fc = env.replicating_follower().await;
                fc.wal.append_async(&entry(1, 0), None).await.unwrap();
                fc
            };
            env.fs.fail_at(n);
            let result = new_term(&fc, 2).await;
            env.fs.stop_failing();
            let _ = fc.close().await;
            result.err()
        });
        match failed {
            Some(FollowerError::Unavailable { context, .. }) => contexts.push(context),
            Some(err) => panic!("{n}: {err}"),
            None => {}
        }
    }
    assert!(
        contexts.iter().any(|c| c == "persistent term failed"),
        "{contexts:?}"
    );
    assert!(
        contexts.iter().any(|c| c == "wal sync failed"),
        "{contexts:?}"
    );
    assert!(
        contexts.iter().any(|c| c == "get head entry failed"),
        "{contexts:?}"
    );
}

#[test]
fn test_follower_controller_new_term_rejects_term_fenced_while_waiting_for_the_lock() {
    simulate(async |env| {
        let fc = env.open().await;
        new_term(&fc, 1).await.unwrap();
        let lock = fc.rw_mutex.read().await;
        let fenced = {
            let fc = Rc::clone(&fc);
            env.runtime.spawn(async move { new_term(&fc, 2).await })
        };
        env.runtime.sleep(Duration::from_millis(1)).await;
        fc.term.set(3);
        drop(lock);
        let err = fenced.await.unwrap_err();
        assert!(
            matches!(
                err,
                FollowerError::InvalidTerm {
                    term: 2,
                    current: 3
                }
            ),
            "{err}"
        );
        let err = new_term(&fc, 2).await.unwrap_err();
        assert!(
            matches!(
                err,
                FollowerError::InvalidTerm {
                    term: 2,
                    current: 3
                }
            ),
            "{err}"
        );
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_truncate_fails_when_wal_truncate_fails() {
    let mut failures = Vec::new();
    for n in 1.. {
        let failed = simulate(async |env| {
            let fc = env.replicating_follower().await;
            append(&fc, 1, 0..3).await;
            new_term(&fc, 2).await.unwrap();
            env.fs.fail_at(n);
            let result = truncate(&fc, 2, 1, 0).await;
            env.fs.stop_failing();
            let _ = fc.close().await;
            result.err()
        });
        match failed {
            Some(err) => failures.push(err.to_string()),
            None => break,
        }
    }
    assert!(!failures.is_empty());
    for failure in failures {
        assert!(
            failure.starts_with(
                "failed to truncate wal. truncate-offset: 0 - wal-last-offset: 2: oxia: resource \
                 unavailable; "
            ),
            "{failure}"
        );
    }
}

#[test]
fn test_follower_controller_truncate_refuses_below_the_commit_offset() {
    simulate(async |env| {
        env.write_db(1, 0..2).await;
        let fc = env.open().await;
        append(&fc, 1, 0..3).await;
        assert_eq!(fc.commit_offset(), 1);

        new_term(&fc, 2).await.unwrap();
        let err = truncate(&fc, 2, 1, 0).await.unwrap_err();
        assert!(
            matches!(
                err,
                FollowerError::TruncateBelowCommitOffset {
                    offset: 0,
                    commit_offset: 1
                }
            ),
            "{err}"
        );
        assert_eq!(
            err.to_string(),
            "truncating below the commit offset. truncate-offset: 0 - commit-offset: 1: oxia: \
             resource conflict"
        );
        assert_eq!(fc.status(), ServingStatus::FENCED);
        assert_eq!(fc.wal.last_offset(), 2);
        let resp = truncate(&fc, 2, 1, 1).await.unwrap();
        assert_eq!(resp.head_entry_id.offset, 1);
        assert_eq!(fc.wal.last_offset(), 1);
        fc.close().await.unwrap();
    });
}

#[test]
fn test_follower_controller_delete_and_close_fail_when_the_files_fail() {
    for delete_shard in [true, false] {
        let mut failures = 0;
        for n in 1.. {
            let failed = simulate(async |env| {
                let fc = env.replicating_follower().await;
                append(&fc, 1, 0..1).await;
                env.fs.fail_at(n);
                let result = if delete_shard {
                    delete(&fc, 1).await.map(|_| ())
                } else {
                    fc.close().await
                };
                env.fs.stop_failing();
                result.err()
            });
            match failed {
                Some(err) if delete_shard => {
                    assert!(
                        err.to_string().starts_with("delete follower failed: "),
                        "{err}"
                    );
                    failures += 1;
                }
                Some(_) => failures += 1,
                None => break,
            }
        }
        assert!(failures > 0);
    }
}

#[test]
fn test_follower_controller_error_statuses() {
    let errors = [
        (FollowerError::Closed, Code::FailedPrecondition),
        (FollowerError::Busy, Code::FailedPrecondition),
        (
            FollowerError::TruncateBelowCommitOffset {
                offset: 0,
                commit_offset: 1,
            },
            Code::FailedPrecondition,
        ),
        (
            FollowerError::InvalidTerm {
                term: 1,
                current: 2,
            },
            Code::FailedPrecondition,
        ),
        (
            FollowerError::UnsupportedFeatures {
                term: 1,
                features: Vec::new(),
            },
            Code::FailedPrecondition,
        ),
        (
            FollowerError::InvalidStatus {
                status: ServingStatus::FENCED,
            },
            Code::FailedPrecondition,
        ),
        (
            unavailable("x", FollowerError::Wal(WalError::Closed)),
            Code::Unavailable,
        ),
        (FollowerError::Wal(WalError::Closed), Code::Unknown),
        (FollowerError::Db(DbError::Closed), Code::Unknown),
        (
            FollowerError::Apply(StateMachineError::UnknownEntryType),
            Code::Unknown,
        ),
    ];
    for (error, code) in errors {
        let message = error.to_string();
        let status = Status::from(error);
        assert_eq!(status.code(), code, "{message}");
        assert_eq!(status.message(), message);
    }
    assert_eq!(
        unavailable("x", FollowerError::Db(DbError::Closed)).to_string(),
        format!("x: oxia: resource unavailable; {}", DbError::Closed)
    );
}

struct Env {
    kv: Factory<SimFs>,
    wal: wal::Factory<SimFs>,
    runtime: Runtime,
    fs: SimFs,
}

impl Env {
    fn new(fs: SimFs, runtime: Runtime) -> Self {
        let kv = Factory::new(
            StoreEnv::new(fs.clone(), runtime.clone()),
            FactoryOptions {
                data_dir: "data".into(),
                cache_size_mb: 1,
                use_wal: false,
                sync_data: false,
            },
        );
        let wal = wal::Factory::new(
            fs.clone(),
            runtime.clone(),
            wal::FactoryOptions {
                base_dir: "wal".into(),
                log: wal::Options {
                    segment_size: 128 * 1024,
                    sync_data: true,
                },
                ..wal::FactoryOptions::default()
            },
        );
        Env {
            kv,
            wal,
            runtime,
            fs,
        }
    }

    async fn open(&self) -> Rc<FollowerController<SimFs>> {
        FollowerController::new(
            &self.kv,
            &self.wal,
            self.runtime.clone(),
            NAMESPACE,
            SHARD,
            None,
        )
        .await
        .unwrap()
    }

    async fn open_db(&self) -> Db<SimFs> {
        Db::open(&self.kv, NAMESPACE, SHARD, Some(Encoder::Hierarchical))
            .await
            .unwrap()
    }

    async fn write_db(&self, term: i64, offsets: std::ops::Range<i64>) {
        let db = self.open_db().await;
        for offset in offsets {
            apply(&db, &entry(term, offset)).await;
        }
        db.update_term(term, &TermOptions::default(), 0)
            .await
            .unwrap();
        db.close().await.unwrap();
    }

    async fn replicating_follower(&self) -> Rc<FollowerController<SimFs>> {
        let fc = self.open().await;
        new_term(&fc, 1).await.unwrap();
        truncate(&fc, 1, 1, INVALID_OFFSET).await.unwrap();
        fc
    }

    async fn follower_with_records(&self) -> Rc<FollowerController<SimFs>> {
        self.write_db(1, 0..2).await;
        let fc = self.open().await;
        append(&fc, 1, 0..2).await;
        fc
    }

    async fn eventually(&self, condition: impl Fn() -> bool) {
        for _ in 0..1000 {
            if condition() {
                return;
            }
            self.runtime.sleep(Duration::from_millis(10)).await;
        }
        panic!("the condition never held");
    }
}

fn simulate<T>(test: impl AsyncFnOnce(Env) -> T) -> T {
    let simulation = Simulation::new(1);
    let env = Env::new(SimFs::new(), simulation.runtime());
    crate::tests::logged(|| simulation.block_on(test(env)))
}

fn entry(term: i64, offset: i64) -> LogEntry {
    let mut entry = write_entry(offset, puts(vec![put("a", offset.to_string())]));
    entry.term = term;
    entry
}

async fn append(fc: &FollowerController<SimFs>, term: i64, offsets: std::ops::Range<i64>) {
    for offset in offsets {
        fc.wal
            .append_async(&entry(term, offset), None)
            .await
            .unwrap();
    }
    fc.wal.sync().await.unwrap();
}

async fn apply<F: Fs>(db: &Db<F>, entry: &LogEntry) {
    let bytes = entry.encode_to_vec();
    let view = LogEntryView::decode_view(&bytes).unwrap();
    apply_log_entry(db, &view, &mut NoOpCallback, &mut WriteResponse::default())
        .await
        .unwrap();
}

async fn new_term<F: Fs + 'static>(
    fc: &FollowerController<F>,
    term: i64,
) -> Result<NewTermResponse, FollowerError> {
    let request = NewTermRequest {
        shard: SHARD,
        term,
        ..NewTermRequest::default()
    };
    new_term_with(fc, &request).await
}

async fn new_term_with<F: Fs + 'static>(
    fc: &FollowerController<F>,
    request: &NewTermRequest,
) -> Result<NewTermResponse, FollowerError> {
    let bytes = request.encode_to_vec();
    fc.new_term(&NewTermRequestView::decode_view(&bytes).unwrap())
        .await
}

async fn truncate<F: Fs + 'static>(
    fc: &FollowerController<F>,
    term: i64,
    head_term: i64,
    head_offset: i64,
) -> Result<TruncateResponse, FollowerError> {
    let request = TruncateRequest {
        shard: SHARD,
        term,
        head_entry_id: EntryId {
            term: head_term,
            offset: head_offset,
            ..EntryId::default()
        }
        .into(),
        ..TruncateRequest::default()
    };
    let bytes = request.encode_to_vec();
    fc.truncate(&TruncateRequestView::decode_view(&bytes).unwrap())
        .await
}

fn get_status<F: Fs + 'static>(
    fc: &FollowerController<F>,
) -> Result<GetStatusResponse, FollowerError> {
    let bytes = GetStatusRequest {
        shard: SHARD,
        ..GetStatusRequest::default()
    }
    .encode_to_vec();
    fc.get_status(&GetStatusRequestView::decode_view(&bytes).unwrap())
}

async fn delete<F: Fs + 'static>(
    fc: &FollowerController<F>,
    term: i64,
) -> Result<DeleteShardResponse, FollowerError> {
    let bytes = DeleteShardRequest {
        namespace: NAMESPACE.into(),
        shard: SHARD,
        term,
        ..DeleteShardRequest::default()
    }
    .encode_to_vec();
    fc.delete(&DeleteShardRequestView::decode_view(&bytes).unwrap())
        .await
}

fn head(response: &NewTermResponse) -> (i64, i64) {
    (response.head_entry_id.term, response.head_entry_id.offset)
}
