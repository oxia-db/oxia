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

use oxia_common::feature::Features;
use oxia_common::url::path_escape;
use oxia_proto::replication::Feature;

use oxia_common::compare::Encoder;

use super::*;
use crate::db::tests::{EPHEMERAL_KEYS_ABOVE_SLASH, EPHEMERAL_KEYS_BELOW_SLASH};
use crate::db::tests::{session_of, shadow_of};

/// The key of a session is the prefix of the sessions, a '/' and the id in 16
/// hexadecimal digits, with a sign if it is negative, as Go's `%016x` formats
/// it, which `key_to_id` reads back; a shadow key adds a '/' and the key of
/// the record, escaped.
#[test]
fn test_session_key() {
    let mut key = Vec::new();
    session_key(0xc0de, &mut key);
    assert_eq!(key, b"__oxia/session/000000000000c0de");
    assert_eq!(key_to_id(&key), Some(0xc0de));
    session_key(-1, &mut key);
    assert_eq!(key, b"__oxia/session/-000000000000001");
    assert_eq!(key_to_id(&key), Some(-1));
    shadow_key(0xc0de, b"a/b c", &mut key);
    assert_eq!(key, b"__oxia/session/000000000000c0de/a%2Fb%20c");

    for key in ["__oxia/session/", "too_short"] {
        assert_eq!(key_to_id(key.as_bytes()), None, "{key}");
    }
}

/// The id of the key of a session is read as Go's `strconv.ParseInt` reads it
/// in base 16: with an optional sign, the digits in either case, and only if
/// it fits.
#[test]
fn test_key_to_id_parses_as_go() {
    let cases: [(&[u8], Option<i64>); 8] = [
        (b"__oxia/session/+00000000000000f", Some(15)),
        (b"__oxia/session/000000000000C0DE", Some(0xc0de)),
        (b"__oxia/session/7fffffffffffffff", Some(i64::MAX)),
        (b"__oxia/session/1", Some(1)),
        (b"__oxia/session/8000000000000000", None),
        (b"__oxia/session/0x00000000000001", None),
        (b"__oxia/session/\xff", None),
        (b"__oxia/session_0000000000003039", None),
    ];
    for (key, id) in cases {
        assert_eq!(key_to_id(key), id, "{}", key.escape_ascii());
    }
}

/// A key is the key of a session if it has its length and starts with the
/// prefix of the sessions, which, as in Go, is read without its '/'.
#[test]
fn test_is_session_key() {
    let cases = [
        (
            "ShouldReturnTrueForAValidKey",
            "__oxia/session/0000000000003039",
            true,
        ),
        (
            "ShouldReturnFalseForMultipleSlashes",
            "__oxia/session//00000000000030d4",
            false,
        ),
        (
            "ShouldReturnFalseWhenKeyHasTrailingSlash",
            "__oxia/session/00000000000030d4/",
            false,
        ),
        (
            "ShouldReturnFalseWhenMultipleSlashesInPrefix",
            "__oxia//session/00000000000030d4",
            false,
        ),
        (
            "ShouldReturnFalseForNestedKey",
            "__oxia/session/00000000000030d4/nested/extra",
            false,
        ),
        (
            "ShouldReturnFalseForPartiallyCorrectKey",
            "__oxia/session/",
            false,
        ),
        (
            "ShouldReturnFalseForExtraPrefixSegments",
            "__oxia/session/more-path/00000000000030d4",
            false,
        ),
        (
            "ShouldReturnFalseForIncorrectPrefix",
            "__oxia/sessio/00000000000030d4",
            false,
        ),
        (
            "ShouldReturnFalseIfKeyIsTooLong",
            "__oxia/session/0000000000000001extra",
            false,
        ),
        (
            "ShouldReturnFalseIfKeyIsTooShort",
            "__oxia/session/000000000000001",
            false,
        ),
        ("ShouldReturnFalseIfKeyIsEmpty", "", false),
        (
            "PrefixWithoutItsSlash",
            "__oxia/session_0000000000003039",
            true,
        ),
    ];
    for (name, key, expected) in cases {
        assert_eq!(as_session_key(key.as_bytes()).is_some(), expected, "{name}");
    }
}

/// The range of the shadow keys of a session holds all its shadow keys and
/// nothing else, with both key sortings. With the hierarchical sorting it is
/// encoded like the legacy range: the feature changes nothing there.
#[test]
fn test_shadow_keys_range() {
    let escaped = |key: &str| {
        let mut escaped = Vec::new();
        path_escape(key.as_bytes(), &mut escaped);
        escaped
    };
    for key in EPHEMERAL_KEYS_BELOW_SLASH {
        assert!(escaped(key)[0] < b'/', "{key}");
    }
    for key in EPHEMERAL_KEYS_ABOVE_SLASH {
        assert!(escaped(key)[0] > b'/', "{key}");
    }

    let id = 0xc0de;
    let session = session_of(id);
    let session_key: &[u8; SESSION_KEY_LENGTH] = session.as_slice().try_into().unwrap();
    let (legacy_start, legacy_end) = shadow_keys_range(session_key, Features::NONE);
    assert_eq!(legacy_start[..], [&session[..], b"/"].concat());
    assert_eq!(legacy_end[..], [&session[..], b"//"].concat());

    let features = [Feature::FEATURE_EPHEMERAL_CLEANUP_NATURAL_SORTING];
    let (start, end) = shadow_keys_range(session_key, features.into_iter().collect());
    let hierarchical = |key: &[u8]| Encoder::Hierarchical.encode(key, &mut Vec::new()).to_vec();
    assert_eq!(hierarchical(&legacy_start), hierarchical(&start));
    assert_eq!(hierarchical(&legacy_end), hierarchical(&end));

    for encoder in [Encoder::Hierarchical, Encoder::Natural] {
        let encoded = |key: &[u8]| encoder.encode(key, &mut Vec::new()).to_vec();
        let in_range = |key: &[u8]| {
            let key = encoded(key);
            key >= encoded(&start) && key < encoded(&end)
        };
        let ephemeral_keys = EPHEMERAL_KEYS_BELOW_SLASH
            .into_iter()
            .chain(EPHEMERAL_KEYS_ABOVE_SLASH)
            .chain([""]);
        for key in ephemeral_keys {
            let context = format!("{encoder:?}: {key:?}");
            assert!(in_range(&shadow_of(id, key.as_bytes())), "{context}");
            assert!(!in_range(&shadow_of(id - 1, key.as_bytes())), "{context}");
            assert!(!in_range(&shadow_of(id + 1, key.as_bytes())), "{context}");
        }
        for key in [
            session_of(id),
            session_of(id + 1),
            b"a".to_vec(),
            b"~".to_vec(),
        ] {
            assert!(!in_range(&key), "{encoder:?}: {}", key.escape_ascii());
        }
    }
}
