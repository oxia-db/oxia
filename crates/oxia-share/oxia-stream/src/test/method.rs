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

use std::path::Path;

#[cfg(not(target_env = "msvc"))]
use oxia_rt::allocation::allocated_bytes;
use protox::prost_reflect::prost_types::field_descriptor_proto::Type;

use super::*;

#[test]
fn test_find() {
    let cases = [
        (
            Port::Public,
            "/io.oxia.proto.v1.OxiaClient/WriteStream",
            ("io.oxia.proto.v1.OxiaClient", "WriteStream"),
        ),
        // The same handlers, under the former name of the service, which
        // also has the unary Write of the clients that predate WriteStream
        (
            Port::Public,
            "/io.streamnative.oxia.proto.OxiaClient/Write",
            ("io.streamnative.oxia.proto.OxiaClient", "Write"),
        ),
        (
            Port::Internal,
            "/replication.OxiaLogReplication/Replicate",
            ("replication.OxiaLogReplication", "Replicate"),
        ),
        // On both ports
        (
            Port::Public,
            "/grpc.health.v1.Health/List",
            ("grpc.health.v1.Health", "List"),
        ),
        (
            Port::Internal,
            "/grpc.health.v1.Health/Check",
            ("grpc.health.v1.Health", "Check"),
        ),
    ];
    for (port, path, (service, name)) in cases {
        let method = find(port, path).unwrap();
        assert_eq!((method.service, method.name), (service, name));
    }
}

#[test]
fn test_find_unknown_methods() {
    let cases = [
        // The unary Write is gone from the current name of the service
        (
            Port::Public,
            "/io.oxia.proto.v1.OxiaClient/Write",
            "unknown method Write for service io.oxia.proto.v1.OxiaClient",
        ),
        (Port::Public, "", r#"malformed method name: """#),
        (Port::Public, "/Write", r#"malformed method name: "/Write""#),
        // grpc-go needs the leading slash
        (
            Port::Public,
            "io.oxia.proto.v1.OxiaClient/Write",
            r#"malformed method name: "io.oxia.proto.v1.OxiaClient/Write""#,
        ),
        // and takes only one
        (
            Port::Public,
            "//io.oxia.proto.v1.OxiaClient/Write",
            "unknown service /io.oxia.proto.v1.OxiaClient",
        ),
        // A query is part of the name
        (
            Port::Public,
            "/io.oxia.proto.v1.OxiaClient/Write?a=b",
            "unknown method Write?a=b for service io.oxia.proto.v1.OxiaClient",
        ),
        // Each port serves its own services
        (
            Port::Public,
            "/replication.OxiaCoordination/NewTerm",
            "unknown service replication.OxiaCoordination",
        ),
        (
            Port::Internal,
            "/io.oxia.proto.v1.OxiaClient/Write",
            "unknown service io.oxia.proto.v1.OxiaClient",
        ),
        (
            Port::Internal,
            "/replication.OxiaCoordination/Write",
            "unknown method Write for service replication.OxiaCoordination",
        ),
        (
            Port::Public,
            "/grpc.health.v1.Health/Write",
            "unknown method Write for service grpc.health.v1.Health",
        ),
    ];
    for (port, path, message) in cases {
        let status = find(port, path).unwrap_err();
        assert_eq!(status.code(), Code::Unimplemented, "{path}");
        assert_eq!(status.message(), message, "{path}");
    }
}

#[test]
#[cfg(not(target_env = "msvc"))]
fn test_find_allocations() {
    let (n, found) = allocated_bytes(|| find(Port::Public, "/io.oxia.proto.v1.OxiaClient/Read"));
    assert_eq!(found.unwrap().name, "Read");
    assert_eq!(n, 0);
}

/// A method equals itself only: the same one under the former name of the
/// service is another.
#[test]
fn test_method_eq() {
    let methods: Vec<_> = all(Port::Public).chain(&INTERNAL).collect();
    for (i, method) in methods.iter().enumerate() {
        for (j, other) in methods.iter().enumerate() {
            assert_eq!(method == other, i == j, "{method:?}, {other:?}");
        }
    }
}

/// The tables have the methods of the services that the Go server registers on
/// its ports, as `common/proto` and gRPC declare them: their streams, their
/// requests, and the `int64 shard` field of the request, which locates a
/// call that isn't client streaming. A client-streaming call is located by
/// its headers, which the handlers of `WriteStream`, `Replicate` and
/// `SendSnapshot` read.
#[test]
fn test_methods_match_the_protos() {
    let crate_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let files = protox::compile(
        [
            "client.proto",
            "compat/client_grpc_sn.proto",
            "replication.proto",
            "grpc/health/v1/health.proto",
        ],
        ["../../../common/proto", "../oxia-proto/grpc-proto"].map(|dir| crate_dir.join(dir)),
    )
    .unwrap()
    .file;
    let messages: Vec<_> = files
        .iter()
        .flat_map(|file| {
            file.message_type
                .iter()
                .map(move |message| (format!("{}.{}", file.package(), message.name()), message))
        })
        .collect();
    let tables = [
        (
            CLIENT.iter().chain(&FORMER_CLIENT).collect::<Vec<_>>(),
            &[CLIENT_SERVICE, FORMER_CLIENT_SERVICE][..],
        ),
        (
            INTERNAL.iter().collect(),
            &[
                "replication.OxiaCoordination",
                "replication.OxiaLogReplication",
            ],
        ),
        (HEALTH.iter().collect(), &[HEALTH_SERVICE]),
    ];
    for (table, services) in tables {
        let mut declared = Vec::new();
        for file in &files {
            for service in &file.service {
                let service_name = format!("{}.{}", file.package(), service.name());
                if !services.contains(&service_name.as_str()) {
                    continue;
                }
                for method in &service.method {
                    let request = method.input_type().trim_start_matches('.');
                    let kind = match (method.client_streaming(), method.server_streaming()) {
                        (false, false) => Kind::Unary,
                        (false, true) => Kind::ServerStreaming,
                        (true, false) => Kind::ClientStreaming,
                        (true, true) => Kind::BidiStreaming,
                    };
                    let shard = if kind.client_streaming() {
                        match method.name() {
                            "WriteStream" | "Replicate" | "SendSnapshot" => ShardIn::Header,
                            _ => ShardIn::None,
                        }
                    } else {
                        let (_, message) =
                            messages.iter().find(|(name, _)| name == request).unwrap();
                        message
                            .field
                            .iter()
                            .find(|field| field.name() == "shard")
                            .map_or(ShardIn::None, |field| {
                                assert_eq!(field.r#type(), Type::Int64, "{request}");
                                ShardIn::Field {
                                    number: u32::try_from(field.number()).unwrap(),
                                    optional: field.proto3_optional(),
                                }
                            })
                    };
                    declared.push((
                        service_name.clone(),
                        method.name().to_owned(),
                        kind,
                        shard,
                        request.to_owned(),
                    ));
                }
            }
        }
        let mut served: Vec<_> = table
            .iter()
            .map(|method| {
                (
                    method.service.to_owned(),
                    method.name.to_owned(),
                    method.kind,
                    method.shard,
                    method.request.to_owned(),
                )
            })
            .collect();
        declared.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
        served.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
        assert_eq!(served, declared);
    }
}

/// The table of `OxiaClient` is built at compile time, where no test sees it
/// built: built at run time, it is the one that the public port serves.
#[test]
fn test_client() {
    let methods = |table: &[Method]| -> Vec<_> {
        table
            .iter()
            .map(|method| {
                (
                    method.service,
                    method.name,
                    method.kind,
                    method.shard,
                    method.lookup,
                    method.request,
                )
            })
            .collect()
    };
    assert_eq!(methods(&client(CLIENT_SERVICE)), methods(&CLIENT));
    assert_eq!(
        methods(&former_client(FORMER_CLIENT_SERVICE)),
        methods(&FORMER_CLIENT)
    );
}

/// A method looks up the shard of a call only if it has one: the services'
/// tests check what each answers when the core doesn't run it.
#[test]
fn test_methods_look_up_a_shard_only_if_they_have_one() {
    for method in all(Port::Public).chain(&INTERNAL) {
        assert_eq!(
            method.shard == ShardIn::None,
            method.lookup == Lookup::None,
            "{method:?}"
        );
    }
}

#[test]
fn test_method_decode() {
    let write = find(Port::Public, "/io.oxia.proto.v1.OxiaClient/WriteStream").unwrap();
    let request = WriteRequest {
        shard: Some(3),
        ..Default::default()
    };
    assert_eq!(write.decode(&request.encode_to_vec()), Ok(()));

    // Field 1 as a string
    let status = write.decode(b"\x0a\x01a").unwrap_err();
    assert_eq!(status.code(), Code::Internal);
    assert!(
        status
            .message()
            .starts_with("error decoding the request message: "),
        "{}",
        status.message()
    );
}

#[test]
fn test_kind_client_streaming() {
    let kinds = [
        (Kind::Unary, false),
        (Kind::ServerStreaming, false),
        (Kind::ClientStreaming, true),
        (Kind::BidiStreaming, true),
    ];
    for (kind, client_streaming) in kinds {
        assert_eq!(kind.client_streaming(), client_streaming, "{kind:?}");
    }
}
