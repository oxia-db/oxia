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
use crate::error::DbError;

/// A control request whose commit fails leaves the database as it was: its
/// features and its commit offset, and the request then applies. Go fails each
/// of the puts into the batch too, which fail only past 4 GiB in roble. The
/// simulated filesystem fails each of the operations of the commit in turn, in
/// the log of a store that keeps one.
#[test]
fn test_db_process_control_request_fails_when_write_fails() {
    Runtime::block_on_compio(|runtime| async move {
        let checksum = Feature::FEATURE_DB_CHECKSUM;
        let mut failures = 0;
        for n in 1.. {
            let stores = Stores::new(runtime.clone(), true);
            let db = stores.open(Encoder::Natural).await;
            let ops = stores.fs.ops();
            stores.fs.fail_at(n);
            let enabled = enable_features(&db, &[checksum], 0).await;
            stores.fs.stop_failing();
            let failed = stores.fs.ops() - ops >= n;
            let errored = enabled.is_err();
            if let Err(err) = enabled {
                assert!(err.to_string().contains("simulated failure"), "{n}: {err}");
                assert!(!db.features().contains(checksum), "{n}");
                assert_eq!(
                    db.read_commit_offset().await.unwrap(),
                    INVALID_OFFSET,
                    "{n}"
                );
                enable_features(&db, &[checksum], 0).await.unwrap();
            }
            assert!(db.features().contains(checksum), "{n}");
            assert_eq!(db.read_commit_offset().await.unwrap(), 0, "{n}");
            db.close().await.unwrap();
            failures += usize::from(errored);
            if !failed {
                break;
            }
        }
        assert!(failures > 0);
    })
    .expect("compio starts");
}

/// A control request that enables a feature that this binary doesn't support
/// fails, and enables none of its features, in memory or in the store.
#[test]
fn test_db_process_control_request_rejects_unsupported_feature() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let unknown = EnumValue::from(999);
        let request = ControlRequest {
            value: FeatureEnableRequest {
                features: vec![Feature::FEATURE_DB_CHECKSUM.into(), unknown],
                ..Default::default()
            }
            .into(),
            ..Default::default()
        };
        let err = control_at(&db, &request, 0, 0).await.unwrap_err();
        let rejected =
            matches!(&err, DbError::UnsupportedFeatures(features) if *features == [unknown]);
        assert!(rejected, "{err}");
        let expected = "features not supported by this binary: [Unknown(999)]";
        assert_eq!(err.to_string(), expected);
        assert_eq!(db.features(), Features::NONE);
        db.close().await.unwrap();

        let db = stores.open(Encoder::Natural).await;
        assert_eq!(db.features(), Features::NONE);
        db.close().await.unwrap();
    });
}

/// A control request of no known type fails, and records nothing. Go's
/// message is "unknown control request type".
#[test]
fn test_db_process_control_request_rejects_unknown_type() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        let request = ControlRequest::default();
        let err = control_at(&db, &request, 0, 0).await.unwrap_err();
        assert!(matches!(err, DbError::UnsupportedControlRequest), "{err}");
        assert_eq!(err.to_string(), "unsupported control request");
        assert!(std::error::Error::source(&err).is_none());
        assert_eq!(db.read_commit_offset().await.unwrap(), INVALID_OFFSET);
        db.close().await.unwrap();
    });
}

/// A control request that records the checksum returns the checksum of the
/// writes before it, which it leaves as it is, and records its offset as
/// applied. Go tests it through the state machine.
#[test]
fn test_db_process_control_request_records_checksum() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        enable_features(&db, &[Feature::FEATURE_DB_CHECKSUM], 0)
            .await
            .unwrap();
        write(&db, &puts(vec![put("a", "v")]), 1).await.unwrap();
        let checksum = db.checksum();
        assert!(!checksum.is_zero());

        let request = ControlRequest {
            value: RecordChecksumRequest::default().into(),
            ..Default::default()
        };
        assert_eq!(control_at(&db, &request, 2, 0).await.unwrap(), checksum);
        assert_eq!(db.checksum(), checksum);
        assert_eq!(db.read_commit_offset().await.unwrap(), 2);
        db.close().await.unwrap();
    });
}
