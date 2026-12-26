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

use oxia_checksum::Checksum;
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::Status;
use oxia_rt::Runtime;
use roble::sim::SimFs;

use super::*;
use crate::split::filter::tests::{key_in_range, split_ranges};
use crate::split::notifications::{INHERITED_NOTIFICATIONS_OPEN, InheritedNotificationsSplit};
use crate::tests::{
    Stores, control_entry, feature_enable, follow, key_exists, put, puts, record_term, simulate,
    status_of, write_entry,
};
use crate::{Change, Database, DatabaseReader, Db, TermConfig, Written};

/// The left child of a parent that has every hash.
fn left_child() -> SplitRange {
    SplitRange {
        hash_range: split_ranges().0,
        parent_hash_range: Some(HashRange {
            min: 0,
            max: u32::MAX,
            ..HashRange::default()
        }),
    }
}

/// A key of the left child, and one of the other.
fn keys() -> [String; 2] {
    let (left, right) = split_ranges();
    [
        key_in_range("key-{}", &left),
        key_in_range("key-{}", &right),
    ]
}

/// The database of a child that starts from the snapshot of its parent: a record of each child, up
/// to the entry 1, and the term 3, which pins `features`.
async fn of_parent(stores: &Stores, features: &[Feature]) -> Db<SimFs> {
    let db = stores.open(Encoder::Natural).await;
    let checksum = feature_enable(&[Feature::FEATURE_DB_CHECKSUM]);
    follow(&db, &control_entry(0, checksum)).await.unwrap();
    let records = keys().map(|key| put(key, "v")).to_vec();
    follow(&db, &write_entry(1, puts(records))).await.unwrap();
    let config = TermConfig {
        notifications_enabled: true,
        features: features.iter().map(|&feature| feature.into()).collect(),
        ..TermConfig::default()
    };
    record_term(&db, 3, &config, 0).await.unwrap();
    db
}

/// Makes `db` the database of the left child.
async fn split(db: &Db<SimFs>) -> Result<Written, DbError> {
    let change = Change::Split {
        range: &left_child(),
        timestamp: 0,
    };
    db.write(change).await
}

/// Without the deferred filter, the records of the other child go, and the checksum of the parent
/// with them. The filter records the term of the parent, for its entries, and the entries applied
/// stay so: all of it once it opens again too.
#[test]
fn a_split_deletes_the_records_of_the_other_child() {
    simulate(async |stores| {
        let db = of_parent(&stores, &[]).await;
        assert_ne!(db.checksum(), Checksum(0));
        split(&db).await.unwrap();

        let check = async |db: &Db<SimFs>| {
            let [kept, other] = keys();
            assert!(key_exists(db, kept.as_bytes()).await);
            assert!(!key_exists(db, other.as_bytes()).await);
            let range = left_child().hash_range;
            let filter = SplitFilter {
                min_hash: range.min,
                max_hash: range.max,
                parent_term: 3,
            };
            assert_eq!(db.reader.inner.split_filter.get(), Some(filter));
            assert_eq!(db.checksum(), Checksum(0));
            assert!(!db.reader().is_split_pending());
            assert_eq!(db.reader().applied_offset(), 1);
        };
        check(&db).await;
        db.close().await.unwrap();
        let db = stores.open(Encoder::Natural).await;
        check(&db).await;
        db.close().await.unwrap();
    });
}

/// With the deferred filter, which the term of the parent pins, the child holds the records of the
/// other one until its steps delete them, and its reads skip them. It delivers the notifications of
/// its side of the range of the parent.
#[test]
fn a_split_with_the_deferred_filter_keeps_the_records_of_the_other_child() {
    simulate(async |stores| {
        let db = of_parent(&stores, &[Feature::FEATURE_SPLIT_DEFERRED_FILTER]).await;
        let checksum = db.checksum();
        split(&db).await.unwrap();

        let check = async |db: &Db<SimFs>| {
            let [kept, other] = keys();
            for key in [&kept, &other] {
                assert!(key_exists(db, key.as_bytes()).await, "{key}");
            }
            assert_eq!(status_of(db, &kept).await, Status::OK);
            assert_eq!(status_of(db, &other).await, Status::KEY_NOT_FOUND);
            assert!(db.reader().is_split_pending());
            let filter = db.reader.inner.deferred_split_filter().unwrap();
            assert_eq!(filter.hash_range(), left_child().hash_range);
            assert_eq!(filter.parent_term, 3);
            assert_eq!(db.reader.inner.split_filter.get(), None);
            let inherited = InheritedNotificationsSplit {
                last_offset: INHERITED_NOTIFICATIONS_OPEN,
                min_hash: 0,
                max_hash: left_child().hash_range.max,
            };
            assert_eq!(
                *db.reader.inner.inherited_notifications.borrow(),
                [inherited]
            );
            assert_eq!(db.checksum(), checksum);
            assert_eq!(db.reader().applied_offset(), 1);
        };
        check(&db).await;
        db.close().await.unwrap();
        let db = stores.open(Encoder::Natural).await;
        check(&db).await;
        db.close().await.unwrap();
    });
}

/// A split that fails, as the disk does, can be done again once the database opens again: a store
/// whose MANIFEST failed records nothing more until then.
#[test]
fn a_split_that_fails_can_be_done_again() {
    Runtime::block_on_compio(|runtime| async move {
        for features in [&[][..], &[Feature::FEATURE_SPLIT_DEFERRED_FILTER]] {
            let mut failures = 0;
            for n in 1.. {
                let stores = Stores::new(runtime.clone(), true);
                let mut db = of_parent(&stores, features).await;
                let ops = stores.fs.ops();
                stores.fs.fail_at(n);
                let result = split(&db).await;
                stores.fs.stop_failing();
                let failed = stores.fs.ops() - ops >= n;
                if let Err(err) = result {
                    assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
                    failures += 1;
                    let _ = db.close().await;
                    db = stores.open(Encoder::Natural).await;
                    split(&db).await.unwrap();
                }
                let [kept, other] = keys();
                assert_eq!(status_of(&db, &kept).await, Status::OK, "{n}");
                assert_eq!(status_of(&db, &other).await, Status::KEY_NOT_FOUND, "{n}");
                // What fails can also be the cleanup after the split, which fails the close
                let _ = db.close().await;
                if !failed {
                    break;
                }
            }
            assert!(failures > 0, "{features:?}");
        }
    })
    .expect("compio starts");
}
