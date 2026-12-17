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

use buffa::Message;
use oxia_proto::io::oxia::proto::v1::{GetRequest, GetResponse, KeyComparisonType, Status};
use oxia_proto::replication::{
    BecomeLeaderRequest, NewTermOptions, NewTermRequest, NewTermRequestView,
};
use oxia_runtime::Simulation;
use roble::sim::SimFs;

use super::*;
use crate::controller::statemachine::tests::{control_entry, write_entry};
use crate::db::NoOpCallback;
use crate::db::kvstore::GetBuf;
use crate::db::kvstore::{Factory, FactoryOptions, StoreEnv};
use crate::db::tests::{Logs, feature_enable, put, puts};

const NAMESPACE: &str = "default";
const SHARD: i64 = 1;

#[test]
fn test_leader_controller_not_initialized() {
    simulate(async |env| {
        let lc = env.open().await;
        assert_eq!(lc.term(), INVALID_TERM);
        assert_eq!(lc.status(), ServingStatus::NOT_MEMBER);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_become_leader_no_fencing() {
    simulate(async |env| {
        let lc = env.open().await;
        let err = become_leader(&lc, 1, 1, &[]).await.unwrap_err();
        assert!(
            matches!(
                err,
                LeaderError::InvalidStatus {
                    status: ServingStatus::NOT_MEMBER
                }
            ),
            "{err}"
        );
        assert_eq!(err.to_string(), "oxia: invalid status");
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_become_leader_rf1() {
    simulate(async |env| {
        let lc = env.open().await;
        let response = new_term(&lc, 1).await.unwrap();
        assert_eq!(head(&response), (INVALID_TERM, INVALID_OFFSET));
        assert_eq!(response.commit_offset, Some(INVALID_OFFSET));
        assert_eq!(lc.status(), ServingStatus::FENCED);

        become_leader(&lc, 1, 1, &[]).await.unwrap();
        assert_eq!(lc.status(), ServingStatus::LEADER);
        assert_eq!(lc.term(), 1);
        assert_eq!(lc.wal.last_offset(), INVALID_OFFSET);
        assert_eq!(next_offset(&lc), 0);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_term_persistent() {
    simulate(async |env| {
        let lc = env.open().await;
        let response = new_term(&lc, 5).await.unwrap();
        assert_eq!(head(&response), (INVALID_TERM, INVALID_OFFSET));
        assert_eq!(lc.term(), 5);
        assert_eq!(lc.status(), ServingStatus::FENCED);
        lc.close().await.unwrap();

        let lc = env.open().await;
        assert_eq!(lc.term(), 5);
        assert_eq!(lc.status(), ServingStatus::FENCED);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_fence_term() {
    simulate(async |env| {
        env.update_term(5).await;
        let lc = env.open().await;
        assert_eq!(lc.term(), 5);
        assert_eq!(lc.status(), ServingStatus::FENCED);

        let err = new_term(&lc, 4).await.unwrap_err();
        assert!(
            matches!(
                err,
                LeaderError::InvalidTerm {
                    term: 4,
                    current: 5
                }
            ),
            "{err}"
        );
        assert_eq!(err.to_string(), "oxia: invalid term");
        assert_eq!(lc.status(), ServingStatus::FENCED);

        let response = new_term(&lc, 5).await.unwrap();
        assert_eq!(head(&response), (INVALID_TERM, INVALID_OFFSET));
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_become_leader_term() {
    simulate(async |env| {
        env.update_term(5).await;
        let lc = env.open().await;
        for term in [4, 6] {
            let err = become_leader(&lc, term, 1, &[]).await.unwrap_err();
            assert!(matches!(err, LeaderError::InvalidTerm { .. }), "{err}");
        }
        become_leader(&lc, 5, 1, &[]).await.unwrap();
        assert_eq!(lc.status(), ServingStatus::LEADER);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_new_term_rejects_the_term_it_leads() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        become_leader(&lc, 1, 1, &[]).await.unwrap();

        let err = new_term(&lc, 1).await.unwrap_err();
        assert!(
            matches!(
                err,
                LeaderError::InvalidStatus {
                    status: ServingStatus::LEADER
                }
            ),
            "{err}"
        );
        assert_eq!(lc.status(), ServingStatus::LEADER);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_new_term_rejects_unsupported_feature() {
    simulate(async |env| {
        let lc = env.open().await;
        let request = NewTermRequest {
            shard: SHARD,
            term: 1,
            options: NewTermOptions {
                features: vec![EnumValue::from(999)],
                ..NewTermOptions::default()
            }
            .into(),
            ..NewTermRequest::default()
        };
        let err = new_term_with(&lc, &request).await.unwrap_err();
        assert!(
            matches!(&err, LeaderError::UnsupportedFeatures { term: 1, features } if *features == [EnumValue::from(999)]),
            "{err}"
        );
        assert_eq!(
            err.to_string(),
            "term 1 pins features [Unknown(999)] not supported by this binary: oxia: unsupported \
             features"
        );
        assert_eq!(lc.term(), INVALID_TERM);
        assert_eq!(lc.status(), ServingStatus::NOT_MEMBER);

        // The controller is still usable for a term with supported features
        let request = NewTermRequest {
            shard: SHARD,
            term: 1,
            options: NewTermOptions {
                enable_notifications: true,
                features: vec![Feature::FEATURE_DB_CHECKSUM.into()],
                ..NewTermOptions::default()
            }
            .into(),
            ..NewTermRequest::default()
        };
        let response = new_term_with(&lc, &request).await.unwrap();
        assert!(response.features_enabled.is_empty());
        assert_eq!(lc.status(), ServingStatus::FENCED);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_new_term_records_its_options() {
    simulate(async |env| {
        let lc = env.open().await;
        let request = NewTermRequest {
            shard: SHARD,
            term: 1,
            options: NewTermOptions {
                enable_notifications: false,
                features: vec![EnumValue::from(Feature::FEATURE_DB_CHECKSUM)],
                ..NewTermOptions::default()
            }
            .into(),
            ..NewTermRequest::default()
        };
        new_term_with(&lc, &request).await.unwrap();
        let (term, options) = lc.db.read_term().await.unwrap();
        assert_eq!(term, 1);
        assert!(!options.notifications_enabled);
        assert_eq!(
            options.features,
            [EnumValue::from(Feature::FEATURE_DB_CHECKSUM)]
        );
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_become_leader_rejects_missing_enabled_feature() {
    simulate(async |env| {
        let feature = Feature::FEATURE_DB_CHECKSUM;
        env.update_term(1).await;
        env.apply(&control_entry(0, feature_enable(&[feature])))
            .await;
        let lc = env.open().await;
        let response = new_term(&lc, 1).await.unwrap();
        assert_eq!(response.features_enabled, [EnumValue::from(feature)]);

        let err = become_leader(&lc, 1, 1, &[]).await.unwrap_err();
        assert!(
            matches!(&err, LeaderError::MissingFeatures { term: 1, features } if *features == [EnumValue::from(feature)]),
            "{err}"
        );
        assert_eq!(
            err.to_string(),
            "cannot lead term 1: features [FEATURE_DB_CHECKSUM] are enabled in the database \
             but not supported by the whole ensemble: oxia: unsupported features"
        );
        assert_eq!(lc.status(), ServingStatus::FENCED);
        assert!(lc.state.borrow().tracker.is_none());

        become_leader(&lc, 1, 1, &[feature]).await.unwrap();
        assert_eq!(lc.status(), ServingStatus::LEADER);
        lc.close().await.unwrap();
    });
}

/// The entries that the log holds past the database's commit offset are
/// committed by an entry of the new term, then applied, before the leader
/// serves.
#[test]
fn test_leader_controller_become_leader_commits_earlier_terms_with_an_entry_of_its_term() {
    simulate(async |env| {
        env.append_writes(0..3).await;
        let lc = env.open().await;
        let response = new_term(&lc, 2).await.unwrap();
        assert_eq!(head(&response), (1, 2));
        assert_eq!(response.commit_offset, Some(INVALID_OFFSET));

        become_leader(&lc, 2, 1, &[]).await.unwrap();
        assert_eq!(lc.wal.last_offset(), 3);
        let mut buf = Vec::new();
        let mut reader = lc.wal.reader(2).unwrap();
        let record = reader.read_next(&mut buf).await.unwrap();
        let entry = LogEntryView::decode_view(record.payload).unwrap();
        assert_eq!((entry.term, entry.offset, entry.value), (2, 3, NO_OP_VALUE));

        assert_eq!(lc.db.read_commit_offset().await.unwrap(), 3);
        assert_eq!(lc.applied_offset.get(), 3);
        assert_eq!(next_offset(&lc), 4);
        for key in ["key-0", "key-1", "key-2"] {
            assert_eq!(get(&lc.db, key).await.status, Status::OK, "{key}");
        }

        let response = new_term(&lc, 3).await.unwrap();
        assert_eq!(head(&response), (2, 3));
        assert_eq!(response.commit_offset, Some(3));
        lc.close().await.unwrap();
    });
}

/// A database that holds a prefix of the log gets only the entries after its
/// commit offset: those it holds aren't applied again.
#[test]
fn test_leader_controller_become_leader_applies_after_the_database_commit_offset() {
    simulate(async |env| {
        env.append_writes(0..4).await;
        for offset in 0..2 {
            let request = puts(vec![put(format!("key-{offset}"), "v")]);
            env.apply(&write_entry(offset, request)).await;
        }
        let lc = env.open().await;
        let response = new_term(&lc, 2).await.unwrap();
        assert_eq!(head(&response), (1, 3));
        assert_eq!(response.commit_offset, Some(1));

        become_leader(&lc, 2, 1, &[]).await.unwrap();
        assert_eq!(lc.db.read_commit_offset().await.unwrap(), 4);
        // Each key holds the version of its only put: applied again, the
        // first two would take new versions, and push the others' along
        for (offset, key) in ["key-0", "key-1", "key-2", "key-3"].into_iter().enumerate() {
            let found = get(&lc.db, key).await;
            let version = found.version.as_option().unwrap();
            assert_eq!(version.version_id, offset as i64, "{key}");
            assert_eq!(version.modifications_count, 0, "{key}");
        }
        lc.close().await.unwrap();
    });
}

/// A leader whose log is committed has no entry to append for its term.
#[test]
fn test_leader_controller_become_leader_with_a_committed_wal() {
    simulate(async |env| {
        env.append_writes(0..3).await;
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();
        become_leader(&lc, 2, 1, &[]).await.unwrap();
        lc.close().await.unwrap();

        let lc = env.open().await;
        new_term(&lc, 3).await.unwrap();
        become_leader(&lc, 3, 1, &[]).await.unwrap();
        assert_eq!(lc.wal.last_offset(), 3);
        assert_eq!(next_offset(&lc), 4);
        lc.close().await.unwrap();
    });
}

/// A leader seeded from a snapshot has an empty log, and a database at the
/// offset of the snapshot: its entries continue after it.
#[test]
fn test_leader_controller_become_leader_with_empty_wal_after_snapshot() {
    simulate(async |env| {
        env.apply(&write_entry(9, puts(vec![put("a", "0")]))).await;
        let lc = env.open().await;
        let response = new_term(&lc, 1).await.unwrap();
        assert_eq!(head(&response), (INVALID_TERM, 9));
        assert_eq!(response.commit_offset, Some(9));

        become_leader(&lc, 1, 1, &[]).await.unwrap();
        assert_eq!(lc.wal.last_offset(), INVALID_OFFSET);
        assert_eq!(next_offset(&lc), 10);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_become_leader_rejects_replication() {
    simulate(async |env| {
        let lc = env.open().await;
        new_term(&lc, 1).await.unwrap();
        let err = become_leader(&lc, 1, 3, &[]).await.unwrap_err();
        assert!(
            matches!(
                err,
                LeaderError::Replication {
                    replication_factor: 3
                }
            ),
            "{err}"
        );
        assert_eq!(
            err.to_string(),
            "the replication to followers is not supported yet: replication factor 3"
        );

        let request = BecomeLeaderRequest {
            shard: SHARD,
            term: 1,
            replication_factor: 1,
            follower_maps: [("follower".to_owned(), EntryId::default())]
                .into_iter()
                .collect(),
            ..BecomeLeaderRequest::default()
        };
        let err = become_leader_with(&lc, &request).await.unwrap_err();
        assert!(matches!(err, LeaderError::Replication { .. }), "{err}");
        assert_eq!(lc.status(), ServingStatus::FENCED);
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_become_leader_fails_when_the_wal_entries_cant_be_applied() {
    simulate(async |env| {
        let mut entry = write_entry(0, puts(vec![put("a", "0")]));
        entry.value = vec![0xff];
        env.append(&entry).await;
        let lc = env.open().await;
        new_term(&lc, 2).await.unwrap();

        let err = become_leader(&lc, 2, 1, &[]).await.unwrap_err();
        assert!(
            matches!(err, LeaderError::Apply(StateMachineError::InvalidEntry(_))),
            "{err}"
        );
        assert_eq!(lc.status(), ServingStatus::FENCED);
        assert!(lc.state.borrow().tracker.is_none());
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_error_messages() {
    simulate(async |env| {
        let lc = env.open().await;
        let err = LeaderError::from(lc.wal.reader(-5).unwrap_err());
        assert!(matches!(err, LeaderError::Wal(_)), "{err}");
        assert!(err.to_string().starts_with("not found"), "{err}");
        let err = LeaderError::from(DbError::Closed);
        assert_eq!(err.to_string(), "the database is closed");
        let err = LeaderError::from(QuorumAckError::Closed);
        assert_eq!(
            err.to_string(),
            "the tracker of the acknowledgments is closed"
        );
        lc.close().await.unwrap();
    });
}

#[test]
fn test_leader_controller_logs() {
    let logs = capture_logs(|| {
        simulate(async |env| {
            env.apply(&control_entry(
                0,
                feature_enable(&[Feature::FEATURE_DB_CHECKSUM]),
            ))
            .await;
            let lc = env.open().await;
            let request = NewTermRequest {
                shard: SHARD,
                term: 1,
                options: NewTermOptions {
                    features: vec![EnumValue::from(999)],
                    ..NewTermOptions::default()
                }
                .into(),
                ..NewTermRequest::default()
            };
            new_term_with(&lc, &request).await.unwrap_err();
            new_term(&lc, 1).await.unwrap();
            become_leader(&lc, 1, 1, &[]).await.unwrap_err();
            become_leader(&lc, 1, 1, &[Feature::FEATURE_DB_CHECKSUM])
                .await
                .unwrap();
            lc.close().await.unwrap();
        });
    });
    assert_eq!(
        logs,
        [
            "INFO oxia_dataserver::controller::lead::leader_controller: Created leader controller \
             namespace=\"default\" shard=1 term=-1",
            "WARN oxia_dataserver::controller::lead::leader_controller: Rejecting new term: it \
             pins features not supported by this binary namespace=\"default\" shard=1 term=1 \
             unsupported=[Unknown(999)]",
            "INFO oxia_dataserver::controller::lead::leader_controller: Leader successfully \
             initialized in new term namespace=\"default\" shard=1 term=1 head_term=-1 \
             head_offset=0 commit_offset=0",
            "WARN oxia_dataserver::controller::lead::leader_controller: Refusing to lead: the \
             ensemble does not support features already enabled on the shard \
             namespace=\"default\" shard=1 term=1 missing=[FEATURE_DB_CHECKSUM]",
            "INFO oxia_dataserver::controller::lead::leader_controller: Started leading the shard \
             namespace=\"default\" shard=1 term=1",
            "INFO oxia_dataserver::controller::lead::leader_controller: Closed leader controller \
             namespace=\"default\" shard=1",
        ]
    );
}

#[test]
fn test_db_provider() {
    simulate(async |env| {
        let db = Rc::new(env.open_db().await);
        let provider = DbProvider {
            db: Rc::downgrade(&db),
            applied_offset: Rc::new(Cell::new(7)),
        };
        assert_eq!(provider.commit_offset(), 7);
        provider.flush_database().await.unwrap();
        Rc::into_inner(db).unwrap().close().await.unwrap();
        provider.flush_database().await.unwrap();
    });
}

struct Env {
    kv: Factory<SimFs>,
    wal: wal::Factory<SimFs>,
    runtime: Runtime,
}

impl Env {
    async fn open(&self) -> LeaderController<SimFs> {
        LeaderController::open(
            &self.kv,
            &self.wal,
            self.runtime.clone(),
            NAMESPACE,
            SHARD,
            Some(Encoder::Hierarchical),
        )
        .await
        .unwrap()
    }

    async fn open_db(&self) -> Db<SimFs> {
        Db::open(&self.kv, NAMESPACE, SHARD, Some(Encoder::Hierarchical))
            .await
            .unwrap()
    }

    async fn update_term(&self, term: i64) {
        let db = self.open_db().await;
        db.update_term(term, &TermOptions::default(), 0)
            .await
            .unwrap();
        db.close().await.unwrap();
    }

    async fn apply(&self, entry: &LogEntry) {
        let db = self.open_db().await;
        let bytes = entry.encode_to_vec();
        let view = LogEntryView::decode_view(&bytes).unwrap();
        apply_log_entry(&db, &view, &mut NoOpCallback, &mut WriteResponse::default())
            .await
            .unwrap();
        db.close().await.unwrap();
    }

    async fn append_writes(&self, offsets: std::ops::Range<i64>) {
        for offset in offsets {
            let request = puts(vec![put(format!("key-{offset}"), "v")]);
            self.append(&write_entry(offset, request)).await;
        }
    }

    async fn append(&self, entry: &LogEntry) {
        let wal = self
            .wal
            .new_wal(NAMESPACE, SHARD, NoProvider)
            .await
            .unwrap();
        wal.append(entry).await.unwrap();
        wal.close().await.unwrap();
    }
}

struct NoProvider;

impl CommitOffsetProvider for NoProvider {
    fn commit_offset(&self) -> i64 {
        INVALID_OFFSET
    }

    async fn flush_database(&self) -> Result<(), Box<dyn std::error::Error>> {
        Ok(())
    }
}

fn simulate<T>(test: impl AsyncFnOnce(Env) -> T) -> T {
    let simulation = Simulation::new(1);
    let fs = SimFs::new();
    let runtime = simulation.runtime();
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
        fs,
        runtime.clone(),
        wal::FactoryOptions {
            base_dir: "wal".into(),
            ..wal::FactoryOptions::default()
        },
    );
    simulation.block_on(test(Env { kv, wal, runtime }))
}

async fn new_term(lc: &LeaderController<SimFs>, term: i64) -> Result<NewTermResponse, LeaderError> {
    let request = NewTermRequest {
        shard: SHARD,
        term,
        ..NewTermRequest::default()
    };
    new_term_with(lc, &request).await
}

async fn new_term_with(
    lc: &LeaderController<SimFs>,
    request: &NewTermRequest,
) -> Result<NewTermResponse, LeaderError> {
    let bytes = request.encode_to_vec();
    lc.new_term(&NewTermRequestView::decode_view(&bytes).unwrap())
        .await
}

async fn become_leader(
    lc: &LeaderController<SimFs>,
    term: i64,
    replication_factor: u32,
    features: &[Feature],
) -> Result<(), LeaderError> {
    let request = BecomeLeaderRequest {
        shard: SHARD,
        term,
        replication_factor,
        features_supported: features.iter().map(|f| (*f).into()).collect(),
        ..BecomeLeaderRequest::default()
    };
    become_leader_with(lc, &request).await
}

async fn become_leader_with(
    lc: &LeaderController<SimFs>,
    request: &BecomeLeaderRequest,
) -> Result<(), LeaderError> {
    let bytes = request.encode_to_vec();
    lc.become_leader(&BecomeLeaderRequestView::decode_view(&bytes).unwrap())
        .await
}

fn head(response: &NewTermResponse) -> (i64, i64) {
    (response.head_entry_id.term, response.head_entry_id.offset)
}

fn next_offset(lc: &LeaderController<SimFs>) -> i64 {
    lc.state
        .borrow()
        .tracker
        .as_ref()
        .unwrap()
        .peek_next_offset()
}

async fn get(db: &Db<SimFs>, key: &str) -> GetResponse {
    let request = GetRequest {
        key: key.into(),
        include_value: true,
        comparison_type: KeyComparisonType::EQUAL.into(),
        ..GetRequest::default()
    };
    let bytes = request.encode_to_vec();
    let view = oxia_proto::io::oxia::proto::v1::GetRequestView::decode_view(&bytes).unwrap();
    let mut response = GetResponse::default();
    db.get(&view, &mut GetBuf::new(), &mut response)
        .await
        .unwrap();
    response
}

fn capture_logs(run: impl FnOnce()) -> Vec<String> {
    let _other = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let logs = Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_writer({
            let logs = logs.clone();
            move || logs.clone()
        })
        .finish();
    tracing::subscriber::with_default(subscriber, run);
    logs.text()
        .lines()
        .filter(|line| line.contains(" oxia_dataserver::controller::lead::leader_controller"))
        .map(|line| line.trim_start().to_owned())
        .collect()
}
