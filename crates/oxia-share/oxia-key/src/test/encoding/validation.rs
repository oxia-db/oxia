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

#[test]
fn test_validate_namespace() {
    for (namespace, error) in [
        ("default", None),
        ("my-namespace", None),
        ("my_namespace", None),
        ("my.ns", None),
        ("ns123", None),
        ("a", None),
        ("", Some("must not be empty")),
        ("../evil", Some("path traversal sequence")),
        ("..", Some("path traversal sequence")),
        ("a..b", Some("path traversal sequence")),
        ("ns/evil", Some("path separator")),
        ("ns\\evil", Some("path separator")),
        (".hidden", Some("invalid characters")),
        ("-invalid", Some("invalid characters")),
        ("my namespace", Some("invalid characters")),
        ("MANIFEST", Some("reserved")),
        ("manifest", Some("reserved")),
        ("MANIFEST-1", None),
        ("snapshots", Some("reserved")),
        ("Snapshots", Some("reserved")),
        ("snapshots-1", None),
        // Not in the Go test: a letter outside ASCII, which Go's pattern
        // refuses as well
        ("é", Some("invalid characters")),
    ] {
        match (validate_namespace(namespace), error) {
            (Ok(()), None) => {}
            (Err(err), Some(message)) => {
                assert!(err.to_string().contains(message), "{namespace:?}: {err}");
            }
            (result, _) => panic!("{namespace:?}: {result:?}"),
        }
    }
}

/// The messages are those of the Go errors, which quote the namespace unless it
/// is empty. Not in the Go tests.
#[test]
fn test_validate_namespace_messages() {
    for (namespace, message) in [
        ("", "namespace must not be empty"),
        (
            "a..b",
            "namespace \"a..b\" contains invalid path traversal sequence",
        ),
        ("a/b", "namespace \"a/b\" contains invalid path separator"),
        ("a b", "namespace \"a b\" contains invalid characters"),
        (
            "manifest",
            "namespace \"manifest\" is reserved: it collides with the data server manifest file",
        ),
        (
            "Snapshots",
            "namespace \"Snapshots\" is reserved: it collides with the data server snapshots \
             directory",
        ),
    ] {
        let err = validate_namespace(namespace).unwrap_err();
        assert_eq!(err.to_string(), message);
    }
}

#[test]
fn test_is_sequence_value() {
    assert!(is_sequence_value(b"00000000000000000005"));
    assert!(!is_sequence_value(b"05"));
    assert!(!is_sequence_value(b"0000000000000000000x"));
    assert!(!is_sequence_value(b"/0000000000000000000"));
}
