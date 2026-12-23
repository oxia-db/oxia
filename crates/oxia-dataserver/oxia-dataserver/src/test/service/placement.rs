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

use buffa::Message;
use http::HeaderMap;
use oxia_dsapi::method::find_method;
use oxia_proto::io::oxia::proto::v1::WriteRequest;

/// The shard that routes a call is the one that the handler decodes, whatever
/// else the message has.
#[test]
fn test_find_shard_as_the_decode() {
    let group = |depth| {
        let mut message = Vec::new();
        message.extend(std::iter::repeat_n(&b"\xa3\x01"[..], depth).flatten());
        message.extend(std::iter::repeat_n(&b"\xa4\x01"[..], depth).flatten());
        message
    };
    let cases = [
        ("empty", vec![], None),
        ("shard", b"\x08\x05".to_vec(), Some(5)),
        ("the last value", b"\x08\x05\x08\x07".to_vec(), Some(7)),
        (
            "negative",
            b"\x08\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01".to_vec(),
            Some(-1),
        ),
        (
            "after the other fields",
            b"\x78\x01\x79\x01\x02\x03\x04\x05\x06\x07\x08\x7a\x01\x00\x7d\x01\x02\x03\x04\x08\x09"
                .to_vec(),
            Some(9),
        ),
        ("in a group", b"\xa3\x01\x08\x05\xa4\x01".to_vec(), None),
        ("groups 100 deep", group(100), None),
    ];
    let write = find_method("/io.oxia.proto.v1.OxiaClient/Write").unwrap();
    let find = |message: &[u8]| write.find_shard(&HeaderMap::new(), message);
    for (name, message, expected) in cases {
        assert_eq!(find(&message), expected, "{name}");
        let decoded = WriteRequest::decode_from_slice(&message).unwrap();
        assert_eq!(decoded.shard, expected, "{name}");
    }

    // The handler refuses these, whichever slot it runs on
    let malformed = [
        // A fixed64, whose bytes read as a varint and two fields
        (
            "not a varint",
            b"\x09\x05\x78\x01\x78\x01\x7a\x01\x00".to_vec(),
        ),
        ("cut short", b"\x08\x80".to_vec()),
        (
            "too long",
            b"\x08\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01".to_vec(),
        ),
        ("a field cut short", b"\x7a\x05\x01".to_vec()),
        ("an end of group", b"\x7c".to_vec()),
        ("an invalid wire type", b"\x7e".to_vec()),
        ("field 0", b"\x00".to_vec()),
        ("a group closed by another", b"\xa3\x01\xac\x01".to_vec()),
        ("a group not closed", b"\xa3\x01".to_vec()),
        ("groups 101 deep", group(101)),
    ];
    for (name, message) in malformed {
        assert_eq!(find(&message), None, "{name}");
        assert!(WriteRequest::decode_from_slice(&message).is_err(), "{name}");
    }
    // The shard is found though a put isn't one
    assert_eq!(find(b"\x12\x01\x00\x08\x02"), Some(2));
}
