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
use oxia_common::constant::METADATA_SHARD_ID;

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

/// The messages of Go's readers, as a run of them printed them.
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
            "EOF",
        ),
        (
            read_term(&pairs(&[(METADATA_TERM, "x")])).map(drop),
            "expected integer",
        ),
        (
            read_term(&pairs(&[(METADATA_TERM, "1"), (METADATA_TERM, "2")])).map(drop),
            "Request must include 'term' metadata field only once",
        ),
        (
            read_split_hash_range(&split(&[("x\"'", "5")])).map(drop),
            r#"invalid split hash range min "x\"'": expected integer"#,
        ),
        (
            read_split_hash_range(&split(&[("1", "4294967296")])).map(drop),
            r#"invalid split hash range max "4294967296": unsigned integer overflow on token 4294967296"#,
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
            r#"invalid split parent hash range min "": EOF"#,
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

/// An input, and what Go's `fmt.Sscan` reads from it into an `int64` and into
/// a `uint32`: the integer, or the message of its error.
type GoScan = (
    &'static [u8],
    Result<i64, &'static str>,
    Result<u32, &'static str>,
);

/// Go's scans, as a run of it printed them.
const GO_SCANS: &[GoScan] = &[
    (b"", Err("EOF"), Err("EOF")),
    (b" ", Err("EOF"), Err("EOF")),
    (b"\t", Err("EOF"), Err("EOF")),
    (b"\n", Err("EOF"), Err("EOF")),
    (b"\r\n", Err("EOF"), Err("EOF")),
    (b"42", Ok(42), Ok(42)),
    (b" 42", Ok(42), Ok(42)),
    (b"\t42", Ok(42), Ok(42)),
    (b"\n42", Ok(42), Ok(42)),
    (b"\r\n42", Ok(42), Ok(42)),
    (b"42 ", Ok(42), Ok(42)),
    (b"42abc", Ok(42), Ok(42)),
    (b"42,43", Ok(42), Ok(42)),
    (b"+42", Ok(42), Err("expected integer")),
    (b"-42", Ok(-42), Err("expected integer")),
    (b"+", Err("EOF"), Err("expected integer")),
    (b"-", Err("EOF"), Err("expected integer")),
    (b"- 42", Err("expected integer"), Err("expected integer")),
    (b"+-1", Err("expected integer"), Err("expected integer")),
    (b"0", Ok(0), Ok(0)),
    (b"00", Ok(0), Ok(0)),
    (b"007", Ok(7), Ok(7)),
    (b"0789", Ok(7), Ok(7)),
    (b"08", Ok(0), Ok(0)),
    (b"09", Ok(0), Ok(0)),
    (b"0x1F", Ok(31), Ok(31)),
    (b"0X1f", Ok(31), Ok(31)),
    (
        b"0x",
        Err(r#"strconv.ParseInt: parsing "0x": invalid syntax"#),
        Err(r#"strconv.ParseUint: parsing "0x": invalid syntax"#),
    ),
    (
        b"0xg",
        Err(r#"strconv.ParseInt: parsing "0x": invalid syntax"#),
        Err(r#"strconv.ParseUint: parsing "0x": invalid syntax"#),
    ),
    (b"0b101", Ok(5), Ok(5)),
    (
        b"0B2",
        Err(r#"strconv.ParseInt: parsing "0B": invalid syntax"#),
        Err(r#"strconv.ParseUint: parsing "0B": invalid syntax"#),
    ),
    (
        b"0b",
        Err(r#"strconv.ParseInt: parsing "0b": invalid syntax"#),
        Err(r#"strconv.ParseUint: parsing "0b": invalid syntax"#),
    ),
    (b"0o17", Ok(15), Ok(15)),
    (
        b"0O8",
        Err(r#"strconv.ParseInt: parsing "0O": invalid syntax"#),
        Err(r#"strconv.ParseUint: parsing "0O": invalid syntax"#),
    ),
    (
        b"0o",
        Err(r#"strconv.ParseInt: parsing "0o": invalid syntax"#),
        Err(r#"strconv.ParseUint: parsing "0o": invalid syntax"#),
    ),
    (b"1_000", Ok(1000), Ok(1000)),
    (
        b"1__000",
        Err(r#"strconv.ParseInt: parsing "1__000": invalid syntax"#),
        Err(r#"strconv.ParseUint: parsing "1__000": invalid syntax"#),
    ),
    (
        b"_1",
        Err(r#"strconv.ParseInt: parsing "_1": invalid syntax"#),
        Err(r#"strconv.ParseUint: parsing "_1": invalid syntax"#),
    ),
    (
        b"1_",
        Err(r#"strconv.ParseInt: parsing "1_": invalid syntax"#),
        Err(r#"strconv.ParseUint: parsing "1_": invalid syntax"#),
    ),
    (b"0_1", Ok(1), Ok(1)),
    (b"0x_1f", Ok(31), Ok(31)),
    (b"0b_1", Ok(1), Ok(1)),
    (b"-0x10", Ok(-16), Err("expected integer")),
    (
        b"9223372036854775807",
        Ok(9223372036854775807),
        Err("unsigned integer overflow on token 9223372036854775807"),
    ),
    (
        b"9223372036854775808",
        Err(r#"strconv.ParseInt: parsing "9223372036854775808": value out of range"#),
        Err("unsigned integer overflow on token 9223372036854775808"),
    ),
    (
        b"-9223372036854775808",
        Ok(i64::MIN),
        Err("expected integer"),
    ),
    (
        b"-9223372036854775809",
        Err(r#"strconv.ParseInt: parsing "-9223372036854775809": value out of range"#),
        Err("expected integer"),
    ),
    (
        b"18446744073709551615",
        Err(r#"strconv.ParseInt: parsing "18446744073709551615": value out of range"#),
        Err("unsigned integer overflow on token 18446744073709551615"),
    ),
    (
        b"18446744073709551616",
        Err(r#"strconv.ParseInt: parsing "18446744073709551616": value out of range"#),
        Err(r#"strconv.ParseUint: parsing "18446744073709551616": value out of range"#),
    ),
    (b"4294967295", Ok(4294967295), Ok(4294967295)),
    (
        b"4294967296",
        Ok(4294967296),
        Err("unsigned integer overflow on token 4294967296"),
    ),
    (b"\xc2\xa042", Ok(42), Ok(42)),
    (b"\xe3\x80\x8042", Ok(42), Ok(42)),
    (
        b"\xe2\x80\x8b42",
        Err("expected integer"),
        Err("expected integer"),
    ),
    (b"\xff42", Err("expected integer"), Err("expected integer")),
    (b"\xc2\x85 42", Ok(42), Ok(42)),
    (
        b"\xd9\xa1\xd9\xa2",
        Err("expected integer"),
        Err("expected integer"),
    ),
    (
        b"0x8000000000000000",
        Err(r#"strconv.ParseInt: parsing "0x8000000000000000": value out of range"#),
        Err("unsigned integer overflow on token 0x8000000000000000"),
    ),
    (
        b"-0x8000000000000000",
        Ok(i64::MIN),
        Err("expected integer"),
    ),
    (
        b"0x7fffffffffffffff",
        Ok(9223372036854775807),
        Err("unsigned integer overflow on token 0x7fffffffffffffff"),
    ),
    (b"1e3", Ok(1), Ok(1)),
    (b"1.5", Ok(1), Ok(1)),
    (b" -0", Ok(0), Err("expected integer")),
    (b"+0", Ok(0), Err("expected integer")),
    (b"-0b11", Ok(-3), Err("expected integer")),
    (b"0xFFFFFFFF", Ok(4294967295), Ok(4294967295)),
    (
        b"0x100000000",
        Ok(4294967296),
        Err("unsigned integer overflow on token 0x100000000"),
    ),
    (b"0o37777777777", Ok(4294967295), Ok(4294967295)),
    (
        b"0o40000000000",
        Ok(4294967296),
        Err("unsigned integer overflow on token 0o40000000000"),
    ),
    (
        b"-_1",
        Err(r#"strconv.ParseInt: parsing "-_1": invalid syntax"#),
        Err("expected integer"),
    ),
    (
        b"+_1",
        Err(r#"strconv.ParseInt: parsing "+_1": invalid syntax"#),
        Err("expected integer"),
    ),
    (
        b"0__1",
        Err(r#"strconv.ParseInt: parsing "0__1": invalid syntax"#),
        Err(r#"strconv.ParseUint: parsing "0__1": invalid syntax"#),
    ),
    (
        b"0x__1",
        Err(r#"strconv.ParseInt: parsing "0x__1": invalid syntax"#),
        Err(r#"strconv.ParseUint: parsing "0x__1": invalid syntax"#),
    ),
    (
        b"0_x1",
        Err(r#"strconv.ParseInt: parsing "0_": invalid syntax"#),
        Err(r#"strconv.ParseUint: parsing "0_": invalid syntax"#),
    ),
    (b"\x0b42", Ok(42), Ok(42)),
    (b"\x0c42", Ok(42), Ok(42)),
    (b"\x1c42", Err("expected integer"), Err("expected integer")),
    (b"\xe2\x81\x9f42", Ok(42), Ok(42)),
    (b"\xe2\x80\xaf42", Ok(42), Ok(42)),
    (b"\xe2\x80\xa8\xe2\x80\xa942", Ok(42), Ok(42)),
    (b"\xe1\x9a\x80 7", Ok(7), Ok(7)),
    (b"\xe2\x80\x80\xe2\x80\x8a8", Ok(8), Ok(8)),
    (
        b"99999999999999999999x",
        Err(r#"strconv.ParseInt: parsing "99999999999999999999": value out of range"#),
        Err(r#"strconv.ParseUint: parsing "99999999999999999999": value out of range"#),
    ),
    (b"0x1_f", Ok(31), Ok(31)),
    (b"0b1_0", Ok(2), Ok(2)),
    (b"0o1_7", Ok(15), Ok(15)),
];

#[test]
fn test_scan_as_go() {
    for (input, int64, uint32) in GO_SCANS {
        let scanned = scan_int64(input).map_err(|error| error.to_string());
        assert_eq!(scanned, int64.map_err(str::to_owned), "{input:?}");
        let scanned = scan_uint32(input).map_err(|error| error.to_string());
        assert_eq!(scanned, uint32.map_err(str::to_owned), "{input:?}");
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
