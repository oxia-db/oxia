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

use oxia_ds_key::compare::Encoder;

use super::super::*;
use super::fixtures::*;

#[compio::test]
async fn test_kv_key_range_scan() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Hierarchical).await;
        put_all(&kv, &[b"/root/a", b"/root/b", b"/root/c", b"/root/d"]).await;

        let mut it = kv
            .range_scan(b"/root/a", b"/root/c", NO_INTERNAL_KEYS)
            .await
            .unwrap();
        assert!(it.is_valid());
        assert_eq!(it.key(), b"/root/a");
        assert!(it.next().await.unwrap());
        assert!(it.is_valid());
        assert_eq!(it.key(), b"/root/b");
        assert!(!it.next().await.unwrap());
        assert!(!it.is_valid());

        // Scan with empty result
        let it = kv
            .range_scan(b"/xyz/a", b"/xyz/c", NO_INTERNAL_KEYS)
            .await
            .unwrap();
        assert!(!it.is_valid());
        kv.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_kv_range_scan() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Hierarchical).await;
        put_all(&kv, &[b"/root/a", b"/root/b", b"/root/c", b"/root/d"]).await;

        let mut it = kv
            .range_scan(b"/root/a", b"/root/c", NO_INTERNAL_KEYS)
            .await
            .unwrap();
        assert_eq!(
            entries_of(&mut it).await,
            ["/root/a=v-/root/a", "/root/b=v-/root/b"]
        );
        assert!(!it.is_valid());

        // Scan with empty result
        let it = kv
            .range_scan(b"/xyz/a", b"/xyz/c", NO_INTERNAL_KEYS)
            .await
            .unwrap();
        assert!(!it.is_valid());
        kv.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_kv_range_scan_with_slash_order() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Hierarchical).await;
        put_all(
            &kv,
            &[
                b"/a/a/a/zzzzzz",
                b"/a/b/a/a/a/a",
                b"/a/b/a/c",
                b"/a/b/a/a",
                b"/a/b/a/a/a",
                b"/a/b/a/b",
            ],
        )
        .await;

        let mut it = kv
            .range_scan(b"/a/b/a/", b"/a/b/a//", NO_INTERNAL_KEYS)
            .await
            .unwrap();
        assert_eq!(
            texts(&keys_of(&mut it).await),
            ["/a/b/a/a", "/a/b/a/b", "/a/b/a/c"]
        );
        kv.close().await.unwrap();
    })
    .await;
}

/// A range scan that includes its upper bound returns the key of the bound
/// with the keys of the range, with either encoding. Its end is the smallest
/// stored key after the one of the bound, which with the hierarchical encoding
/// is not the stored key of the bound's key followed by a zero byte for a key
/// that ends in "//". An empty upper bound is the empty key.
#[compio::test]
async fn test_kv_range_scan_include_upper_bound() {
    simulate(async |factory, _| {
        for (shard, encoder) in ENCODERS.into_iter().enumerate() {
            let kv = factory
                .new_kv(NAMESPACE, shard as i64, Some(encoder))
                .await
                .unwrap();
            let mut keys: Vec<&[u8]> = vec![
                b"", b"a", b"a\x00", b"a/", b"a//", b"a//\x00", b"a//b", b"a/b", b"b", b"/", b"//",
                b"/a//",
            ];
            if encoder == Encoder::Natural {
                keys.extend([KEY_BEFORE_INTERNAL_REGION, KEY_AFTER_INTERNAL_REGION]);
            }
            put_all(&kv, &keys).await;
            put_all(&kv, &[b"__oxia/a", b"__oxia/z"]).await;
            let stored = stored_order(encoder, &keys);
            let config = IteratorConfig {
                include_upper_bound: true,
                ..IteratorConfig::default()
            };

            for lower in &keys {
                for upper in &keys {
                    let expected: Vec<&Vec<u8>> = stored
                        .iter()
                        .filter(|key| {
                            compare(&kv, lower, key).is_le() && compare(&kv, key, upper).is_le()
                        })
                        .collect();
                    let mut it = kv.range_scan(lower, upper, config).await.unwrap();
                    let context = format!("{} [{}, {}]", encoder.name(), text(lower), text(upper));
                    assert_eq!(
                        texts(&keys_of(&mut it).await),
                        texts(&expected),
                        "{context}"
                    );
                }
            }
            kv.close().await.unwrap();
        }
    })
    .await;
}

#[compio::test]
async fn test_kv_range_scan_no_limits() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Hierarchical).await;
        put_all(&kv, &[b"/root/a", b"/root/b", b"/root/c", b"/root/d"]).await;

        // No upper bound
        let mut it = kv
            .range_scan(b"/root/b", b"", NO_INTERNAL_KEYS)
            .await
            .unwrap();
        let expected = [
            "/root/b=v-/root/b",
            "/root/c=v-/root/c",
            "/root/d=v-/root/d",
        ];
        assert_eq!(entries_of(&mut it).await, expected);

        // No lower bound
        let mut it = kv
            .range_scan(b"", b"/root/c", NO_INTERNAL_KEYS)
            .await
            .unwrap();
        assert_eq!(
            entries_of(&mut it).await,
            ["/root/a=v-/root/a", "/root/b=v-/root/b"]
        );

        // Neither
        let mut it = kv.range_scan(b"", b"", NO_INTERNAL_KEYS).await.unwrap();
        let expected = [
            "/root/a=v-/root/a",
            "/root/b=v-/root/b",
            "/root/c=v-/root/c",
            "/root/d=v-/root/d",
        ];
        assert_eq!(entries_of(&mut it).await, expected);
        kv.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_kv_hierarchical_scan_stop() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Hierarchical).await;
        put_all(
            &kv,
            &[
                b"/a",
                b"/b",
                b"/a/a-1",
                b"/a/a-2",
                b"/b/c",
                b"/b/c/b",
                b"/b/c/b/1",
            ],
        )
        .await;

        for (lower, upper, expected) in [
            ("/", "//", &["/a", "/b"][..]),
            ("/a/", "/a//", &["/a/a-1", "/a/a-2"]),
            ("/b/", "/b//", &["/b/c"]),
        ] {
            let mut it = kv
                .range_scan(lower.as_bytes(), upper.as_bytes(), NO_INTERNAL_KEYS)
                .await
                .unwrap();
            assert_eq!(
                texts(&keys_of(&mut it).await),
                expected,
                "[{lower}, {upper})"
            );
        }
        kv.close().await.unwrap();
    })
    .await;
}

/// A scan that leaves out the internal keys still returns the regular keys
/// that sort after them, which an upper bound would leave out.
#[compio::test]
async fn test_kv_scan_skips_internal_region_but_keeps_keys_after_it() {
    simulate(async |factory, _| {
        for (shard, encoder) in ENCODERS.into_iter().enumerate() {
            let kv = factory
                .new_kv(NAMESPACE, shard as i64, Some(encoder))
                .await
                .unwrap();
            put_all(
                &kv,
                &[
                    b"a",
                    b"b",
                    b"__oxia/notifications/0001",
                    b"__oxia/notifications/0002",
                    b"__oxia/session/0001",
                ],
            )
            .await;
            let mut expected = vec![text(b"a"), text(b"b")];
            if encoder == Encoder::Natural {
                // Only the natural encoding sorts regular keys around the
                // internal keys: the hierarchical one sorts these last
                put_all(
                    &kv,
                    &[KEY_BEFORE_INTERNAL_REGION, KEY_AFTER_INTERNAL_REGION],
                )
                .await;
                expected.extend([
                    text(KEY_BEFORE_INTERNAL_REGION),
                    text(KEY_AFTER_INTERNAL_REGION),
                ]);
            }
            assert_eq!(
                texts(&scan_all_keys(&kv, NO_INTERNAL_KEYS).await),
                expected,
                "{}",
                encoder.name()
            );

            // With the internal keys, every key
            let all = texts(&scan_all_keys(&kv, SHOW_INTERNAL_KEYS).await);
            for key in [
                "__oxia/notifications/0001".to_owned(),
                "__oxia/session/0001".to_owned(),
            ]
            .iter()
            .chain(&expected)
            {
                assert!(all.contains(key), "{} {key}", encoder.name());
            }
            kv.close().await.unwrap();
        }
    })
    .await;
}

#[compio::test]
async fn test_kv_key_range_scan_reverse() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Hierarchical).await;
        put_all(&kv, &[b"/root/a", b"/root/b", b"/root/c", b"/root/d"]).await;

        let mut it = kv
            .key_range_scan_reverse(b"/root/a", b"/root/c", NO_INTERNAL_KEYS)
            .await
            .unwrap();
        assert!(it.is_valid());
        assert_eq!(it.key(), b"/root/b");
        assert!(it.prev().await.unwrap());
        assert!(it.is_valid());
        assert_eq!(it.key(), b"/root/a");
        assert!(!it.prev().await.unwrap());
        assert!(!it.is_valid());

        // Scan with empty result
        let it = kv
            .key_range_scan_reverse(b"/xyz/a", b"/xyz/c", NO_INTERNAL_KEYS)
            .await
            .unwrap();
        assert!(!it.is_valid());
        kv.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_kv_reverse_range_scan_no_limits() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Hierarchical).await;
        put_all(&kv, &[b"/root/a", b"/root/b", b"/root/c", b"/root/d"]).await;

        for (lower, upper, expected) in [
            // No upper bound
            ("/root/b", "", &["/root/d", "/root/c", "/root/b"][..]),
            // No lower bound
            ("", "/root/c", &["/root/b", "/root/a"]),
            // Neither
            ("", "", &["/root/d", "/root/c", "/root/b", "/root/a"]),
        ] {
            let mut it = kv
                .key_range_scan_reverse(lower.as_bytes(), upper.as_bytes(), NO_INTERNAL_KEYS)
                .await
                .unwrap();
            assert_eq!(
                texts(&keys_back(&mut it).await),
                expected,
                "[{lower}, {upper})"
            );
        }
        kv.close().await.unwrap();
    })
    .await;
}

#[compio::test]
async fn test_kv_reverse_iterator_value() {
    simulate(async |factory, _| {
        let kv = new_kv(&factory, Encoder::Natural).await;
        let mut batch = kv.write_batch();
        batch.put(b"a", b"value-a").unwrap();
        batch.put(b"b", b"value-b").unwrap();
        batch.commit().await.unwrap();

        let mut it = kv
            .key_range_scan_reverse(b"a", b"c", NO_INTERNAL_KEYS)
            .await
            .unwrap();
        let mut values = Vec::new();
        while it.is_valid() {
            values.push(text(it.value()));
            it.prev().await.unwrap();
        }
        assert_eq!(values, ["value-b", "value-a"]);
        kv.close().await.unwrap();
    })
    .await;
}
