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

use std::time::Duration;

use oxia_db::tests::{
    EPHEMERAL_KEYS_ABOVE_SLASH, EPHEMERAL_KEYS_BELOW_SLASH, index, index_key_of, put, puts,
    shadow_of,
};
use oxia_key::compare::Encoder;
use oxia_proto::io::oxia::proto::v1::{DeleteRequest, WriteRequest};
use oxia_proto::replication::Feature;

use crate::Shard;
use crate::state::leader::session::tests::*;
use crate::state::leader::tests::simulate;

#[compio::test]
async fn test_session_manager_close_deletes_ephemeral_records() {
    for key_sorting in [Encoder::Hierarchical, Encoder::Natural] {
        for feature_enabled in [false, true] {
            simulate(async |env| {
                let features: &[Feature] = if feature_enabled {
                    &[Feature::FEATURE_EPHEMERAL_CLEANUP_NATURAL_SORTING]
                } else {
                    &[]
                };
                let lc = leader(&env, key_sorting, features).await;
                let closed = create_session(&lc, 60_000).await.unwrap();
                let other = create_session(&lc, 60_000).await.unwrap();
                assert_eq!(
                    lc.has_feature(Feature::FEATURE_EPHEMERAL_CLEANUP_NATURAL_SORTING)
                        .await,
                    feature_enabled
                );
                let mut request = puts(vec![ephemeral("other", other), put("regular", "regular")]);
                for key in EPHEMERAL_KEYS_BELOW_SLASH
                    .iter()
                    .chain(&EPHEMERAL_KEYS_ABOVE_SLASH)
                {
                    request.puts.push(ephemeral(key, closed));
                }
                lc.write_and_wait(request).await.unwrap();

                close_session(&lc, closed).await.unwrap();

                for key in EPHEMERAL_KEYS_BELOW_SLASH {
                    assert_eq!(lc.value_of(key.as_bytes()).await, None, "{key}");
                    let shadow = shadow_of(closed, key.as_bytes());
                    assert_eq!(lc.value_of(&shadow).await, None, "{key}");
                }
                let left_behind = key_sorting == Encoder::Natural && !feature_enabled;
                for key in EPHEMERAL_KEYS_ABOVE_SLASH {
                    let record = lc.value_of(key.as_bytes()).await;
                    assert_eq!(record.is_some(), left_behind, "{key}");
                    let shadow = lc.value_of(&shadow_of(closed, key.as_bytes())).await;
                    assert_eq!(shadow.is_some(), left_behind, "{key}");
                }
                assert!(lc.value_of(b"other").await.is_some());
                assert!(lc.value_of(&shadow_of(other, b"other")).await.is_some());
                assert!(lc.value_of(b"regular").await.is_some());
                lc.close().await.unwrap();
            })
            .await;
        }
    }
}

#[compio::test]
async fn test_session_manager_delete_ephemeral_record() {
    simulate(async |env| {
        let lc = leader(&env, Encoder::Hierarchical, &[]).await;
        let id = create_session(&lc, 60_000).await.unwrap();
        let mut put = ephemeral("/a", id);
        put.secondary_indexes.push(index("idx", "0"));
        lc.write_and_wait(puts(vec![put])).await.unwrap();
        let index_key = index_key_of(b"/a", "idx", "0");
        assert!(lc.value_of(&shadow_of(id, b"/a")).await.is_some());
        assert!(lc.value_of(&index_key).await.is_some());

        let delete = WriteRequest {
            deletes: vec![DeleteRequest {
                key: b"/a".to_vec(),
                ..DeleteRequest::default()
            }],
            ..WriteRequest::default()
        };
        lc.write_and_wait(delete).await.unwrap();
        assert_eq!(lc.value_of(b"/a").await, None);
        assert_eq!(lc.value_of(&shadow_of(id, b"/a")).await, None);
        assert_eq!(lc.value_of(&index_key).await, None);

        lc.write_and_wait(puts(vec![self::put("/a", "regular")]))
            .await
            .unwrap();
        close_session(&lc, id).await.unwrap();
        assert_eq!(lc.value_of(b"/a").await.as_deref(), Some(&b"regular"[..]));
        lc.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_session_manager_delete_orphaned_ephemeral_records() {
    simulate(async |env| {
        let lc = leader(&env, Encoder::Natural, &[]).await;
        let closed = create_session(&lc, 60_000).await.unwrap();
        let live = create_session(&lc, 60_000).await.unwrap();
        let mut request = puts(vec![ephemeral("live", live)]);
        for key in EPHEMERAL_KEYS_BELOW_SLASH
            .iter()
            .chain(&EPHEMERAL_KEYS_ABOVE_SLASH)
        {
            request.puts.push(ephemeral(key, closed));
        }
        lc.write_and_wait(request).await.unwrap();
        close_session(&lc, closed).await.unwrap();
        for key in EPHEMERAL_KEYS_ABOVE_SLASH {
            assert!(lc.value_of(key.as_bytes()).await.is_some(), "{key}");
        }

        lc.write_and_wait(puts(vec![
            put("a", "regular"),
            ephemeral_with("A", "live", live),
        ]))
        .await
        .unwrap();
        let not_ephemeral = shadow_of(closed, b"not-ephemeral");
        lc.write_and_wait(puts(vec![
            put(&not_ephemeral, ""),
            put("not-ephemeral", "regular"),
        ]))
        .await
        .unwrap();

        let lc = reopen(&env, lc, Encoder::Natural).await;
        oxia_rt::sleep(Duration::from_secs(1)).await;
        for key in EPHEMERAL_KEYS_ABOVE_SLASH {
            if key == "a" || key == "A" {
                continue;
            }
            assert_eq!(lc.value_of(key.as_bytes()).await, None, "{key}");
            let shadow = shadow_of(closed, key.as_bytes());
            assert_eq!(lc.value_of(&shadow).await, None, "{key}");
        }
        assert_eq!(lc.value_of(b"a").await.as_deref(), Some(&b"regular"[..]));
        assert_eq!(
            lc.value_of(b"not-ephemeral").await.as_deref(),
            Some(&b"regular"[..])
        );
        assert_eq!(lc.value_of(b"A").await.as_deref(), Some(&b"live"[..]));
        assert!(lc.value_of(&shadow_of(live, b"A")).await.is_some());
        assert_eq!(lc.value_of(b"live").await.as_deref(), Some(&b"live"[..]));
        assert!(lc.value_of(&shadow_of(live, b"live")).await.is_some());
        lc.close().await.unwrap();
    })
    .await;
}
