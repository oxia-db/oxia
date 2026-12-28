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

use oxia_crc::Checksum;
use oxia_ds_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::Status;
use roble::sim::SimFs;

use super::*;
use crate::kvstore::tests::{DirFs, NAMESPACE, Stop, cold, files_in, finish_install, simulate_on};
use crate::split::filter::tests::{key_in_range, split_ranges};
use crate::split::notifications::{INHERITED_NOTIFICATIONS_OPEN, InheritedNotificationsSplit};
use crate::tests::{
    Stores, control_entry, feature_enable, follow, key_exists, put, puts, record_term, simulate,
    split, status_of, write_entry,
};
use crate::{Database, DatabaseReader, Db, Factory, INVALID_OFFSET, TermConfig};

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

/// The database of a child that starts from the snapshot of its parent.
async fn of_parent(stores: &Stores, features: &[Feature]) -> Db<SimFs> {
    let mut db = stores.open(Encoder::Natural).await;
    write_parent(&mut db, features).await;
    db
}

/// Makes `db` the database of the parent: a record of each child, up to the entry 1, and the term
/// 3, which pins `features`.
async fn write_parent<F: Fs>(db: &mut Db<F>, features: &[Feature]) {
    let checksum = feature_enable(&[Feature::FEATURE_DB_CHECKSUM]);
    follow(db, &control_entry(0, checksum)).await.unwrap();
    let records = keys().map(|key| put(key, "v")).to_vec();
    follow(db, &write_entry(1, puts(records))).await.unwrap();
    let config = TermConfig {
        notifications_enabled: true,
        features: features.iter().map(|&feature| feature.into()).collect(),
        ..TermConfig::default()
    };
    record_term(db, 3, &config, 0).await.unwrap();
}

/// Without the deferred filter, the records of the other child go, and the checksum of the parent
/// with them. The filter records the term of the parent, for its entries, and the entries applied
/// stay so: all of it once it opens again too.
#[compio::test]
async fn a_split_deletes_the_records_of_the_other_child() {
    simulate(async |stores| {
        let mut db = of_parent(&stores, &[]).await;
        assert_ne!(db.checksum(), Checksum(0));
        split(&mut db, &left_child()).await.unwrap();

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
            assert_eq!(db.split_filter, Some(filter));
            assert_eq!(db.checksum(), Checksum(0));
            assert!(!db.reader().is_split_pending());
            assert_eq!(db.reader().applied_offset(), 1);
        };
        check(&db).await;
        db.close().await.unwrap();
        let db = stores.open(Encoder::Natural).await;
        check(&db).await;
        db.close().await.unwrap();
    })
    .await;
}

/// With the deferred filter, which the term of the parent pins, the child holds the records of the
/// other one until its steps delete them, and its reads skip them. It delivers the notifications of
/// its side of the range of the parent.
#[compio::test]
async fn a_split_with_the_deferred_filter_keeps_the_records_of_the_other_child() {
    simulate(async |stores| {
        let mut db = of_parent(&stores, &[Feature::FEATURE_SPLIT_DEFERRED_FILTER]).await;
        let checksum = db.checksum();
        split(&mut db, &left_child()).await.unwrap();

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
            assert_eq!(db.split_filter, None);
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
    })
    .await;
}

/// A member of the child that stops as it installs the snapshot of the parent, at any operation of
/// the filesystem, has nothing yet, or the records of its range: with those of the other child it
/// would tell the offset of a child, and keep them.
#[compio::test]
async fn a_child_never_has_the_records_of_the_other_one() {
    for features in [&[][..], &[Feature::FEATURE_SPLIT_DEFERRED_FILTER]] {
        for stop in Stop::ALL {
            let mut installed = Vec::new();
            for n in 1.. {
                let (reached, has_records) = stop_install(features, stop, n).await;
                installed.push(has_records);
                if !reached {
                    break;
                }
            }
            assert!(!installed[0], "{features:?}, {stop:?}");
            assert_eq!(installed.pop(), Some(true), "{features:?}, {stop:?}");
        }
    }
}

/// Stops the install of the snapshot of the parent, of `features`, at its operation `n`. Returns
/// whether it got there, and whether the member then has its records.
async fn stop_install(features: &[Feature], stop: Stop, n: u64) -> (bool, bool) {
    simulate_on(DirFs::default(), async |factory, fs| {
        let parent = factory.open(NAMESPACE, 2, Some(Encoder::Natural)).await;
        let mut parent = parent.unwrap();
        write_parent(&mut parent, features).await;
        parent.close().await.unwrap();
        let files = files_in(&fs, &factory.dir(NAMESPACE, 2)).await;
        // The store goes on after some failures, such as that of the removal of an old file
        let (reached, completed) = stop.at(n, &fs, install(&factory, &files)).await;

        let factory = cold(&factory);
        finish_install(&factory).await;
        let child = factory.open(NAMESPACE, 1, Some(Encoder::Natural)).await;
        let child = child.unwrap();
        let [kept, other] = keys();
        let at = format!("{features:?}, {stop:?} at {n}");
        assert_eq!(
            status_of(&child, &other).await,
            Status::KEY_NOT_FOUND,
            "{at}"
        );
        let has_records = status_of(&child, &kept).await == Status::OK;
        assert!(has_records || !completed, "{at}");
        let applied = child.reader().applied_offset();
        assert_eq!(
            applied,
            if has_records { 1 } else { INVALID_OFFSET },
            "{at}"
        );
        child.close().await.unwrap();
        (reached, has_records)
    })
    .await
}

/// Installs `files`, those of the parent, as the store of shard 1, the left child.
async fn install<F: Fs>(factory: &Factory<F>, files: &[(String, Vec<u8>)]) -> Result<(), DbError> {
    let mut loader = factory.load_snapshot(NAMESPACE, 1).await?;
    let installed = async {
        for (name, content) in files {
            loader.add_chunk(name, 0, 1, content).await?;
        }
        loader.finish().await?;
        let range = left_child();
        let mut child = factory.open_snapshot(NAMESPACE, 1, &loader).await?;
        let split = child.keep_range(&range, 0).await;
        split.and(child.close().await)?;
        loader.complete().await
    };
    let installed = installed.await;
    let closed = loader.close().await;
    installed.and(closed)
}
