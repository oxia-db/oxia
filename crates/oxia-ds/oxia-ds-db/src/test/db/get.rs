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

/// A get returns the client identity of the put, with the value or without.
#[compio::test]
async fn test_db_get_client_identity() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let request = puts(vec![PutRequest {
            partition_key: Some(b"pk".to_vec()),
            client_identity: Some(b"client-1".to_vec()),
            secondary_indexes: vec![index("idx", "s")],
            ..put("k", "v")
        }]);
        let response = write(&mut db, &request, 0).await.unwrap();
        assert_eq!(put_statuses(&response), [Status::OK]);

        for request in [get_value("k"), get_by("k", KeyComparisonType::EQUAL)] {
            let found = get(&db, &request).await.unwrap();
            let value = request.include_value.then(|| b"v".to_vec());
            assert_eq!(found.value, value);
            let identity = found.version.client_identity.as_deref();
            assert_eq!(identity, Some(&b"client-1"[..]));
        }
        db.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_db_get_leaves_out_an_empty_value() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let request = puts(vec![put("empty", ""), put("full", "v")]);
        write(&mut db, &request, 0).await.unwrap();

        for comparison in [KeyComparisonType::EQUAL, KeyComparisonType::FLOOR] {
            let request = GetRequest {
                include_value: true,
                ..get_by("empty", comparison)
            };
            let found = get(&db, &request).await.unwrap();
            assert_eq!(status(found.status), Status::OK, "{comparison:?}");
            assert_eq!(found.value, None, "{comparison:?}");
        }
        let mut response = get(&db, &get_value("full")).await.unwrap();
        assert_eq!(response.value.as_deref(), Some(&b"v"[..]));
        let bytes = get_value("empty").encode_to_vec();
        let view = GetRequestView::decode_view(&bytes).unwrap();
        db.reader
            .inner
            .get(&view, &mut GetBuf::new(), &mut response)
            .await
            .unwrap();
        assert_eq!(response.value, None);
        db.close().await.unwrap();
    })
    .await;
}

/// A get finds the record of its key, or the one that its comparison finds
/// from its key, and returns the key of the record found, but for EQUAL. The
/// records are "a", "c", "d" and "e", with the hierarchical encoding. Go gets
/// the values of the EQUAL gets only: the test gets them all.
#[compio::test]
async fn test_db_floor_ceiling() {
    use KeyComparisonType::{CEILING, EQUAL, FLOOR, HIGHER, LOWER};
    let records = [("a", "0"), ("c", "2"), ("d", "3"), ("e", "4")];
    // From each key, the record that each comparison finds, if any
    let cases = [
        ("a", [Some("a"), Some("a"), Some("a"), None, Some("c")]),
        ("b", [None, Some("a"), Some("c"), Some("a"), Some("c")]),
        ("c", [Some("c"), Some("c"), Some("c"), Some("a"), Some("d")]),
        ("d", [Some("d"), Some("d"), Some("d"), Some("c"), Some("e")]),
        ("e", [Some("e"), Some("e"), Some("e"), Some("d"), None]),
    ];
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Hierarchical).await;
        let request = puts(records.map(|(key, value)| put(key, value)).to_vec());
        write(&mut db, &request, 0).await.unwrap();

        for (key, found) in cases {
            for (comparison, found) in [EQUAL, FLOOR, CEILING, LOWER, HIGHER]
                .into_iter()
                .zip(found)
            {
                let request = GetRequest {
                    include_value: true,
                    ..get_by(key, comparison)
                };
                let response = get(&db, &request).await.unwrap();
                let record = found.map(|found| records.iter().find(|(k, _)| *k == found).unwrap());
                let expected = match record {
                    Some((found, value)) => {
                        let found = (comparison != EQUAL).then(|| found.to_string());
                        (Status::OK, found, Some(value.to_string()))
                    }
                    None => (Status::KEY_NOT_FOUND, None, None),
                };
                let response = (
                    status(response.status),
                    response.key.as_deref().map(text),
                    response.value.as_deref().map(text),
                );
                assert_eq!(response, expected, "{key} {comparison:?}");
            }
        }
        db.close().await.unwrap();
    })
    .await;
}

/// A get with a comparison type that doesn't exist fails.
#[compio::test]
async fn test_db_get_unsupported_comparison_type() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Hierarchical).await;
        write(&mut db, &puts(vec![put("a", "0")]), 0).await.unwrap();

        let request = GetRequest {
            comparison_type: EnumValue::from(99),
            ..get_value("a")
        };
        let err = get(&db, &request).await.unwrap_err();
        assert!(matches!(err, DbError::UnsupportedComparison(99)), "{err}");
        assert_eq!(err.to_string(), "unsupported comparison type: 99");
        db.close().await.unwrap();
    })
    .await;
}

/// A get of a record that doesn't decode fails.
#[compio::test]
async fn test_db_get_fails_on_corrupted_record() {
    simulate(async move |stores| {
        let db = stores.open(Encoder::Natural).await;
        put_raw(&db, b"a", &[0xff]).await;

        let err = get(&db, &get_value("a")).await.unwrap_err();
        assert!(
            matches!(&err, DbError::CorruptedRecord { key, .. } if key == b"a"),
            "{err}"
        );
        assert!(std::error::Error::source(&err).is_some());
        db.close().await.unwrap();
    })
    .await;
}

/// A response that is used again says what the get found, as a new one does:
/// the caller keeps one for its gets (D39). Not in the Go tests.
#[compio::test]
async fn test_db_get_reuses_response() {
    simulate(async move |stores| {
        let mut db = stores.open(Encoder::Natural).await;
        let identity = PutRequest {
            client_identity: Some(b"client".to_vec()),
            session_id: Some(5),
            ..put("a", "v")
        };
        put_raw(&db, &session_of(5), b"").await;
        write(&mut db, &puts(vec![identity, put("c", "w")]), 0)
            .await
            .unwrap();

        let requests = [
            get_value("a"),
            // The key found, without the value, nor the client identity and
            // the session of the one before
            get_by("b", KeyComparisonType::CEILING),
            get_value("missing"),
            GetRequest {
                include_value: true,
                ..get_by("b", KeyComparisonType::FLOOR)
            },
            // Without the key, the version and the value of the one before
            get_value("missing"),
        ];
        let (mut response, mut buf) = (GetResponse::default(), GetBuf::new());
        for request in &requests {
            let bytes = request.encode_to_vec();
            let view = GetRequestView::decode_view(&bytes).unwrap();
            db.reader
                .inner
                .get(&view, &mut buf, &mut response)
                .await
                .unwrap();
            assert_eq!(response, get(&db, request).await.unwrap(), "{request:?}");
        }
        db.close().await.unwrap();
    })
    .await;
}
