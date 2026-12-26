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

use super::decode;

/// The ids that the bytes of a `MANIFEST` read as, `None` for an error,
/// against what Go's `json.Unmarshal` reads from them, which a Go run gave. Not
/// in the Go tests.
#[test]
fn test_manifest_decode() {
    for (json, instance_id) in [
        // Go's ReadJSONFromFile reads nothing from an empty file
        (&b""[..], Some(None)),
        (b"{}", Some(None)),
        (b"null", Some(None)),
        (br#"{"instance_id":null}"#, Some(None)),
        (br#"{"instance_id":""}"#, Some(None)),
        (br#" {"instance_id" : "a" } "#, Some(Some("a"))),
        (br#"{"instance_id":"a","other":1}"#, Some(Some("a"))),
        // Of an id that comes twice, the last string wins, and a null leaves it
        (br#"{"instance_id":"a","instance_id":"b"}"#, Some(Some("b"))),
        (br#"{"instance_id":"a","instance_id":""}"#, Some(None)),
        (
            br#"{"instance_id":"a","instance_id":null}"#,
            Some(Some("a")),
        ),
        // The other fields are skipped, whatever their values
        (br#"{"instance_id":"a","x":1e400}"#, Some(Some("a"))),
        (
            br#"{"instance_id":"a","x":{"y":[1,true,null,"z"]}}"#,
            Some(Some("a")),
        ),
        (
            br#"{"instance_id":"\u00e9\ud83d\ude00"}"#,
            Some(Some("é😀")),
        ),
        // Other fields, as Go doesn't fold a dotless i to an i, or a long s to
        // anything but an s
        ("{\"\u{131}nstance_id\":\"a\"}".as_bytes(), Some(None)),
        ("{\"\u{17f}nstance_id\":\"a\"}".as_bytes(), Some(None)),
        (br#"{"instance":"a","instance_ids":"b"}"#, Some(None)),
        // Go refuses these too
        (br#"["a"]"#, None),
        (br#""a""#, None),
        (br#"{"instance_id":5}"#, None),
        (br#"{"instance_id":5,"instance_id":"a"}"#, None),
        (br#"{"instance_id":"a","instance_id":5}"#, None),
        (br#"{"instance_id":"a","x":tru}"#, None),
        (br#"{"instance_id":"a"} x"#, None),
        (b"  ", None),
        // Go reads these: "a" for the fields in another case, and "a\u{fffd}b"
        // for a byte that isn't UTF-8 or a lone surrogate
        (br#"{"Instance_ID":"a"}"#, None),
        (br#"{"INSTANCE_ID":"a"}"#, None),
        ("{\"in\u{17f}tance_id\":\"a\"}".as_bytes(), None),
        (br#"{"instance_id":"a","INSTANCE_ID":"b"}"#, None),
        (b"{\"instance_id\":\"a\xffb\"}", None),
        (br#"{"instance_id":"a\ud800b"}"#, None),
    ] {
        let read = decode(json).ok();
        let expected = instance_id.map(|id| id.map(str::to_owned));
        assert_eq!(read, expected, "{}", json.escape_ascii());
    }
}
