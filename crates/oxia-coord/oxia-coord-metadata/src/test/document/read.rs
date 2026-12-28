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

use serde_json::json;

use super::*;

#[test]
fn test_yaml_to_json_limits_the_aliases() {
    // Nine levels of ten aliases each: a billion items
    let mut yaml = String::from("a0: &a0 [x, x, x, x, x, x, x, x, x, x]\n");
    for level in 1..10 {
        let aliases = vec![format!("*a{}", level - 1); 10].join(", ");
        yaml += &format!("a{level}: &a{level} [{aliases}]\n");
    }
    assert_eq!(
        yaml_to_json(&yaml).unwrap_err(),
        "the aliases copy too much"
    );
}

#[test]
fn test_yaml_to_json_limits_the_depth() {
    for nested in ["[", "{a: ", "- "] {
        yaml_to_json(&nested.repeat(100_000)).unwrap_err();
    }
}

#[test]
fn test_yaml_to_json_refuses_an_alias_of_what_contains_it() {
    assert_eq!(
        yaml_to_json("a: &a [*a]").unwrap_err(),
        "an anchor contains an alias of itself"
    );
}

#[test]
fn test_yaml_to_json_refuses_keys_without_a_text() {
    for (yaml, reason) in [
        ("~: a", "the key of a mapping is null"),
        (
            "? [a]\n: b",
            "the key of a mapping is a mapping or a sequence",
        ),
        (
            "? {a: b}\n: c",
            "the key of a mapping is a mapping or a sequence",
        ),
    ] {
        assert_eq!(yaml_to_json(yaml).unwrap_err(), reason);
    }
}

#[test]
fn test_yaml_to_json_reports_the_place_of_an_error() {
    let error = yaml_to_json("servers:\n- [unterminated").unwrap_err();
    assert!(error.contains("line 2"), "{error}");
}

#[test]
fn test_yaml_to_json_merges() {
    let merged =
        yaml_to_json("a: &a {b: 1, c: 1}\nd: {c: 2, <<: [*a, {b: 3, e: 3}], e: 4}").unwrap();
    // As in Go, a merge replaces what comes before it, and the first of a sequence wins
    assert_eq!(merged["d"], json!({"b": 1, "c": 1, "e": 4}));
    for yaml in ["<<: a", "<<: [a]"] {
        let error = yaml_to_json(yaml).unwrap_err();
        assert!(error.contains("merge key"), "{error}");
    }
}

/// What the parser doesn't give for any text is an error all the same: something else than a node where one
/// starts, and nothing before the document is complete.
#[test]
fn test_reader_refuses_what_is_not_a_node() {
    let mut reader = Reader {
        events: Parser::new_from_str("a"),
        anchors: HashMap::new(),
        aliased_bytes: 0,
    };
    let start = reader.next_event().unwrap();
    assert_eq!(
        reader.read_node(start).unwrap_err(),
        "StreamStart isn't a node"
    );
    while !matches!(reader.next_event().unwrap(), Event::StreamEnd { .. }) {}
    assert_eq!(
        reader.next_event().unwrap_err(),
        "the document isn't complete"
    );
}

/// As Go's `strconv.FormatFloat(value, 'g', -1, 32)`, which makes the keys of floats.
#[test]
fn test_format_float() {
    for (value, text) in [
        (0.0, "0"),
        (1.5, "1.5"),
        (-0.0001, "-0.0001"),
        (0.000_015, "1.5e-05"),
        (100_000.0, "100000"),
        (1_234_567.0, "1.234567e+06"),
        (1e21, "1e+21"),
    ] {
        assert_eq!(format_float(value), text);
    }
}

/// Zeros are what a crash of the machine may leave in the place of the rest of a file: they never end a
/// document, wherever they begin, so that a beginning isn't taken for the whole. Go refuses them too.
#[test]
fn test_yaml_to_json_refuses_zeros() {
    let yaml = "# comment\na: b\n'c': \"d\"\ne: 'f'\ng: [h, {i: 1}]\nj:\n  k: |\n    l\n  m: >-\n    n\no: &p q\nr: *p\ns:\n";
    yaml_to_json(yaml).unwrap();
    for cut in 0..=yaml.len() {
        for zeros in ["\0", "\0\0\0\0\0\0\0\0", "\0\0\n", "\n\0"] {
            let yaml = format!("{}{zeros}", &yaml[..cut]);
            assert!(yaml_to_json(&yaml).is_err(), "{yaml:?}");
        }
    }
}
