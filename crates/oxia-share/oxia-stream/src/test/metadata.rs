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

use http::HeaderValue;
use oxia_rpc::grpc::METADATA_SHARD_ID;

use super::*;

#[test]
fn test_read_header() {
    assert_eq!(
        read_header(&pairs(&[("key", "value")]), "key"),
        Ok(&b"value"[..])
    );

    let missing = read_header(&pairs(&[]), "key").unwrap_err();
    assert!(missing.to_string().contains("must include 'key'"));

    let repeated = read_header(&pairs(&[("key", "a"), ("key", "b")]), "key").unwrap_err();
    assert!(repeated.to_string().contains("only once"));
}

#[test]
fn test_read_header_int64() {
    assert_eq!(read_header_int64(&pairs(&[("key", "42")]), "key"), Ok(42));

    assert!(read_header_int64(&pairs(&[("key", "not-a-number")]), "key").is_err());
}

#[test]
fn test_read_term() {
    assert_eq!(read_term(&pairs(&[(METADATA_TERM, "3")])), Ok(3));

    // A request of a former version doesn't include the term
    assert_eq!(read_term(&pairs(&[])), Ok(-1));
}

#[test]
fn test_read_hash_range_invalid_numbers() {
    let error = read_split_hash_range(&split(&[("low", "200")])).unwrap_err();
    assert!(error.to_string().contains("invalid split hash range min"));

    let error = read_split_hash_range(&split(&[("100", "high")])).unwrap_err();
    assert!(error.to_string().contains("invalid split hash range max"));
}

#[test]
fn test_read_split_hash_range() {
    // Absent
    assert_eq!(read_split_hash_range(&pairs(&[])), Ok(None));

    let valid = read_split_hash_range(&split(&[("100", "200")]));
    assert_eq!(valid, Ok(Some(hash_range(100, 200))));

    let single_value = read_split_hash_range(&split(&[("42", "42")]));
    assert_eq!(single_value, Ok(Some(hash_range(42, 42))));

    // A reversed range makes isHashInRange false for every hash, so the split
    // filter would delete the child's entire dataset. Reject it at the parse
    // boundary instead.
    assert!(read_split_hash_range(&split(&[("200", "100")])).is_err());
}

#[test]
fn test_read_split_parent_hash_range() {
    let split_md = |min, max| {
        pairs(&[
            (METADATA_SPLIT_HASH_RANGE_MIN, "100"),
            (METADATA_SPLIT_HASH_RANGE_MAX, "200"),
            (METADATA_SPLIT_PARENT_HASH_RANGE_MIN, min),
            (METADATA_SPLIT_PARENT_HASH_RANGE_MAX, max),
        ])
    };

    // From a coordinator that predates it
    let predating = pairs(&[
        (METADATA_SPLIT_HASH_RANGE_MIN, "100"),
        (METADATA_SPLIT_HASH_RANGE_MAX, "200"),
    ]);
    assert_eq!(read_split_parent_hash_range(&predating), Ok(None));

    let parent = read_split_parent_hash_range(&split_md("100", "300"));
    assert_eq!(parent, Ok(Some(hash_range(100, 300))));

    assert!(read_split_parent_hash_range(&split_md("300", "100")).is_err());
}

/// The messages are Go's, but for why a number isn't one.
#[test]
fn test_messages() {
    let repeated = pairs(&[("key", "a"), ("key", "b")]);
    let cases = [
        (
            read_header(&repeated, "key").map(drop),
            "Request must include 'key' metadata field only once",
        ),
        (
            read_header(&pairs(&[]), METADATA_SHARD_ID).map(drop),
            "Request must include 'shard-id' metadata field",
        ),
        (
            read_header_int64(&pairs(&[("key", "")]), "key").map(drop),
            "invalid 'key' metadata field: cannot parse integer from empty string",
        ),
        (
            read_term(&pairs(&[(METADATA_TERM, "x")])).map(drop),
            "invalid 'term' metadata field: invalid digit found in string",
        ),
        (
            read_term(&pairs(&[(METADATA_TERM, "1"), (METADATA_TERM, "2")])).map(drop),
            "Request must include 'term' metadata field only once",
        ),
        (
            read_split_hash_range(&split(&[("x\"'", "5")])).map(drop),
            r#"invalid split hash range min "x\"'": invalid digit found in string"#,
        ),
        (
            read_split_hash_range(&split(&[("1", "4294967296")])).map(drop),
            r#"invalid split hash range max "4294967296": number too large to fit in target type"#,
        ),
        (
            read_split_hash_range(&split(&[("7", "3")])).map(drop),
            "invalid split hash range: min 7 is greater than max 3",
        ),
        (
            read_split_parent_hash_range(&pairs(&[
                (METADATA_SPLIT_PARENT_HASH_RANGE_MIN, ""),
                (METADATA_SPLIT_PARENT_HASH_RANGE_MAX, "3"),
            ]))
            .map(drop),
            r#"invalid split parent hash range min "": cannot parse integer from empty string"#,
        ),
        (
            read_split_parent_hash_range(&pairs(&[
                (METADATA_SPLIT_PARENT_HASH_RANGE_MIN, "9"),
                (METADATA_SPLIT_PARENT_HASH_RANGE_MAX, "3"),
            ]))
            .map(drop),
            "invalid split parent hash range: min 9 is greater than max 3",
        ),
    ];
    for (result, message) in cases {
        assert_eq!(result.unwrap_err().to_string(), message);
    }
}

#[test]
fn test_read_header_takes_any_value() {
    // An empty value is one, as in Go
    assert_eq!(read_header(&pairs(&[("key", "")]), "key"), Ok(&b""[..]));

    let mut metadata = HeaderMap::new();
    metadata.insert("key", HeaderValue::from_bytes(b"\xff").unwrap());
    assert_eq!(read_header(&metadata, "key"), Ok(&b"\xff"[..]));
}

#[test]
fn test_read_hash_range_takes_the_first_values() {
    let metadata = pairs(&[
        (METADATA_SPLIT_HASH_RANGE_MIN, "1"),
        (METADATA_SPLIT_HASH_RANGE_MIN, "x"),
        (METADATA_SPLIT_HASH_RANGE_MAX, "5"),
        (METADATA_SPLIT_HASH_RANGE_MAX, "y"),
    ]);

    assert_eq!(read_split_hash_range(&metadata), Ok(Some(hash_range(1, 5))));
}

#[test]
fn test_read_hash_range_needs_both_bounds() {
    for (key, value) in [
        (METADATA_SPLIT_HASH_RANGE_MIN, "x"),
        (METADATA_SPLIT_HASH_RANGE_MAX, "x"),
    ] {
        assert_eq!(read_split_hash_range(&pairs(&[(key, value)])), Ok(None));
    }
}

#[test]
fn test_error_status() {
    let status = Status::from(MetadataError::Missing(METADATA_SHARD_ID));

    // grpc-go answers an error that isn't a status as `Unknown`
    assert_eq!(status.code(), Code::Unknown);
    assert_eq!(
        status.message(),
        "Request must include 'shard-id' metadata field"
    );
    assert!(status.details().is_empty());
}

/// An input, and the `int64` and the `uint32` that it is, if any.
type Number = (&'static [u8], Option<i64>, Option<u32>);

const NUMBERS: &[Number] = &[
    (b"0", Some(0), Some(0)),
    (b"42", Some(42), Some(42)),
    (b"-1", Some(-1), None),
    (b"4294967295", Some(4294967295), Some(u32::MAX)),
    (b"4294967296", Some(4294967296), None),
    (b"9223372036854775807", Some(i64::MAX), None),
    (b"9223372036854775808", None, None),
    (b"-9223372036854775808", Some(i64::MIN), None),
    (b"-9223372036854775809", None, None),
    // Decimal, where Go's scan reads octal
    (b"010", Some(10), Some(10)),
    (b"0789", Some(789), Some(789)),
    // Go's scan takes these: spaces, a base prefix, underscores, and
    // anything after the digits
    (b" 42", None, None),
    (b"42 ", None, None),
    (b"\t42", None, None),
    (b"\xc2\xa042", None, None),
    (b"0x1F", None, None),
    (b"0b11", None, None),
    (b"0o17", None, None),
    (b"1_000", None, None),
    (b"42abc", None, None),
    (b"1.5", None, None),
    (b"1e3", None, None),
    // No number to Go either
    (b"", None, None),
    (b"-", None, None),
    (b"x", None, None),
    (b"\xff42", None, None),
];

#[test]
fn test_numbers_are_decimal_digits() {
    for (input, int64, uint32) in NUMBERS {
        let value = HeaderValue::from_bytes(input).unwrap();

        let metadata = HeaderMap::from_iter([(METADATA_TERM.parse().unwrap(), value.clone())]);
        assert_eq!(read_term(&metadata).ok(), *int64, "{input:?}");

        let metadata = HeaderMap::from_iter([
            (
                METADATA_SPLIT_HASH_RANGE_MIN.parse().unwrap(),
                value.clone(),
            ),
            (METADATA_SPLIT_HASH_RANGE_MAX.parse().unwrap(), value),
        ]);
        let range = uint32.map(|bound| Some(hash_range(bound, bound)));
        assert_eq!(read_split_hash_range(&metadata).ok(), range, "{input:?}");
    }
}

/// The metadata with the `values` of each key, in order.
fn pairs(values: &[(&'static str, &str)]) -> HeaderMap {
    let mut metadata = HeaderMap::new();
    for (key, value) in values {
        metadata.append(*key, HeaderValue::from_str(value).unwrap());
    }
    metadata
}

/// The metadata of a split hash range with these `(min, max)` bounds.
fn split(bounds: &[(&str, &str)]) -> HeaderMap {
    let mut metadata = HeaderMap::new();
    for (min, max) in bounds {
        metadata.append(
            METADATA_SPLIT_HASH_RANGE_MIN,
            HeaderValue::from_str(min).unwrap(),
        );
        metadata.append(
            METADATA_SPLIT_HASH_RANGE_MAX,
            HeaderValue::from_str(max).unwrap(),
        );
    }
    metadata
}

fn hash_range(min: u32, max: u32) -> HashRange {
    HashRange {
        min,
        max,
        ..Default::default()
    }
}
