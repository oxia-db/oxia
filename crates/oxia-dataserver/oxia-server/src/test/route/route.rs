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
use oxia_proto::io::oxia::proto::v1::WriteRequest;
use oxia_shard::tests::simulate;
use protox::prost_reflect::prost_types::field_descriptor_proto::Type;

use super::*;

/// What it means for a call that its slot doesn't run the shard is the call's. Once the server
/// closes, each is to be tried again.
#[test]
fn test_find_the_shard_and_the_leader_that_a_call_is_for() {
    simulate(async |env| {
        let director = &*env.director;
        let shard = director.create(1).unwrap();
        let find = |id| find_shard(director, id, ShardError::NotMember);
        for found in [find(1), find_leader(director, 1)] {
            assert!(Rc::ptr_eq(&found.unwrap(), &shard));
        }
        let error = find(2).unwrap_err();
        assert!(matches!(error, ShardError::NotMember), "{error}");
        let error = find_leader(director, 2).unwrap_err();
        let role = Role::NotMember;
        let not_leader = matches!(error, ShardError::NotLeader { role: r } if r == role);
        assert!(not_leader, "{error}");

        director.close().await;
        for error in [find(2).unwrap_err(), find_leader(director, 2).unwrap_err()] {
            assert!(matches!(error, ShardError::Closed), "{error}");
        }
        assert!(Rc::ptr_eq(&find(1).unwrap(), &shard));
    });
}

#[test]
fn test_find_method() {
    let method = find_method("/io.oxia.proto.v1.OxiaClient/Write").unwrap();
    assert_eq!((method.name, method.opens), ("Write", false));
    // Under the former name of the service, the same one
    let former = find_method("/io.streamnative.oxia.proto.OxiaClient/Write").unwrap();
    assert_eq!(method, former);
    assert!(
        find_method("/replication.OxiaLogReplication/Truncate")
            .unwrap()
            .opens
    );

    for path in [
        "",
        "/Write",
        "io.oxia.proto.v1.OxiaClient/Write",
        "//io.oxia.proto.v1.OxiaClient/Write",
        "/replication.OxiaCoordination/Write",
        // For no shard
        "/io.oxia.proto.v1.OxiaClient/GetShardAssignments",
        "/replication.OxiaCoordination/Handshake",
        "/grpc.health.v1.Health/Check",
    ] {
        assert_eq!(find_method(path), None, "{path}");
    }
}

/// The table has every method of `common/proto` whose request, or whose
/// stream's headers, name a shard, and the field that names it.
#[test]
fn test_methods_match_the_protos() {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../../common/proto");
    let files = protox::compile(["client.proto", "replication.proto"], [dir]).unwrap();
    let mut declared = Vec::new();
    for file in &files.file {
        for service in &file.service {
            for method in &service.method {
                let shard = if method.client_streaming() {
                    // The assignments are for every shard
                    (method.name() != "PushShardAssignments").then_some(ShardIn::Header)
                } else {
                    let request = method.input_type().rsplit('.').next().unwrap();
                    let mut messages = files.file.iter().flat_map(|file| &file.message_type);
                    let message = messages.find(|message| message.name() == request).unwrap();
                    let field = message.field.iter().find(|field| field.name() == "shard");
                    field.map(|field| {
                        assert_eq!(field.r#type(), Type::Int64, "{request}");
                        ShardIn::Field {
                            number: u32::try_from(field.number()).unwrap(),
                            optional: field.proto3_optional(),
                        }
                    })
                };
                let service = format!("{}.{}", file.package(), service.name());
                declared.extend(shard.map(|shard| (service, method.name().to_owned(), shard)));
            }
        }
    }
    let methods = METHODS
        .iter()
        .map(|&(service, name, shard, _)| (service.to_owned(), name.to_owned(), shard));
    let mut methods: Vec<_> = methods.collect();
    methods.sort_by_key(|(service, name, _)| (service.clone(), name.clone()));
    declared.sort_by_key(|(service, name, _)| (service.clone(), name.clone()));
    assert_eq!(methods, declared);
}

#[test]
fn test_find_shard() {
    let none = HeaderMap::new();
    let write = find_method("/io.oxia.proto.v1.OxiaClient/Write").unwrap();
    // Among other fields, and the last one that comes
    assert_eq!(write.find_shard(&none, b"\x12\x01x\x08\x03"), Some(3));
    assert_eq!(write.find_shard(&none, b"\x08\x03\x08\x04"), Some(4));
    // Left out: the handler refuses the call
    assert_eq!(write.find_shard(&none, b""), None);
    // Another type, and cut short
    assert_eq!(write.find_shard(&none, b"\x0a\x01x"), None);
    assert_eq!(write.find_shard(&none, b"\x08"), None);

    // Left out of a request whose field isn't optional: 0
    let status = find_method("/replication.OxiaCoordination/GetStatus").unwrap();
    assert_eq!(status.find_shard(&none, b""), Some(0));
    let negative = b"\x08\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01";
    assert_eq!(status.find_shard(&none, negative), Some(-1));

    let replicate = find_method("/replication.OxiaLogReplication/Replicate").unwrap();
    let mut headers = HeaderMap::new();
    assert_eq!(replicate.find_shard(&headers, b""), None);
    headers.insert(METADATA_SHARD_ID, "7".parse().unwrap());
    assert_eq!(replicate.find_shard(&headers, b""), Some(7));
}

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
