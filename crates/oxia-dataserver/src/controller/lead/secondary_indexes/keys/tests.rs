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

#![cfg_attr(target_env = "msvc", allow(dead_code, unused_imports))]

use crate::db::DbError;
use oxia_common::url::path_escape;

use super::*;
use crate::db::tests::text;

/// The keys of the entry of an index are its secondary key, as the client
/// gave it, and the key of its record, escaped: the name of the index ends at
/// the first '/', and the secondary key at the last separator.
#[test]
fn test_parse_secondary_index_key() {
    let primary_key = b"/primary\x01key";
    let mut escaped = Vec::new();
    path_escape(primary_key, &mut escaped);
    let cases: [(&str, &[u8], &[u8]); 6] = [
        ("standard", b"index/secondary", b"secondary"),
        (
            "separator in secondary key",
            b"index/first\x01second",
            b"first\x01second",
        ),
        ("empty secondary key", b"index/", b""),
        (
            "newline in secondary key",
            b"index/first\nsecond",
            b"first\nsecond",
        ),
        (
            "slash in secondary key",
            b"index/first/second",
            b"first/second",
        ),
        (
            "separator in index name",
            b"in\x01dex/secondary",
            b"secondary",
        ),
    ];
    let mut key = Vec::new();
    for (name, index_and_secondary_key, secondary_key) in cases {
        let entry = [INDEX_KEY_PREFIX, index_and_secondary_key, b"\x01", &escaped].concat();
        let parsed = parse_secondary_index_key(&entry, &mut key).unwrap();
        assert_eq!(parsed, Some(secondary_key), "{name}");
        assert_eq!(key, primary_key, "{name}");
    }
}

/// A key without a separator after the name of its index, or without a '/'
/// that ends the name, or that isn't the key of an index, is not the key of
/// an entry. One whose key of a record doesn't unescape fails.
#[test]
fn test_parse_secondary_index_key_rejects_malformed_key() {
    let mut key = Vec::new();
    for entry in [
        &b"__oxia/idx/index/secondary"[..],
        // The only separator is in the index name
        b"__oxia/idx/in\x01dex/secondary",
        // No '/' ends the index name
        b"__oxia/idx/index\x01primary",
        b"__oxia/session/index/secondary\x01primary",
    ] {
        let parsed = parse_secondary_index_key(entry, &mut key).unwrap();
        assert_eq!(parsed, None, "{}", text(entry));
    }

    let entry = b"__oxia/idx/index/secondary\x01%zz";
    let err = parse_secondary_index_key(entry, &mut key).unwrap_err();
    assert!(matches!(&err, DbError::InvalidIndexEntryKey { key } if key == entry));
    assert_eq!(
        err.to_string(),
        r"invalid secondary index key __oxia/idx/index/secondary\x01%zz"
    );
}
