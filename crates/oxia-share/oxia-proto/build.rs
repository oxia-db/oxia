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

//! Generates the messages of `common/proto`, and of the files under
//! `googleapis` and `grpc-proto`, with buffa, compiled by protox, so that
//! building needs no `protoc`; and with grpc-compio's generator, the traits of the
//! services that the data server serves, and the clients of those that it calls.

use std::collections::BTreeSet;
use std::fmt::Write;
use std::path::{Path, PathBuf};
use std::{env, fs};

use grpc_compio_build::CodeGenBuilder;
use proc_macro2::TokenStream;
use protox::prost::Message;
use protox::prost_reflect::prost_types::field_descriptor_proto::Type;
use protox::prost_reflect::prost_types::{
    DescriptorProto, FileDescriptorProto, MethodDescriptorProto, ServiceDescriptorProto,
};
use quote::quote;

/// The files of `common/proto` that declare messages.
const FILES: [&str; 5] = [
    "admin.proto",
    "client.proto",
    "metadata.proto",
    "replication.proto",
    "storage.proto",
];

/// The file of `OxiaClient` under its former name, on the messages of
/// `client.proto`.
const COMPAT: &str = "compat/client_grpc_sn.proto";

/// The services that the data server and the coordinator serve, with the module of each.
const SERVICES: [(&str, &str); 6] = [
    ("io.oxia.proto.v1.OxiaAdmin", "admin"),
    ("io.oxia.proto.v1.OxiaClient", "v1"),
    ("io.streamnative.oxia.proto.OxiaClient", "compat"),
    ("replication.OxiaCoordination", "replication"),
    ("replication.OxiaLogReplication", "replication"),
    ("grpc.health.v1.Health", "health"),
];

/// The methods that a [client](generate_services) is generated for, by their service: those that
/// the leaders of the shards and the command line call.
const CALLED: [(&str, &[&str]); 2] = [
    ("replication.OxiaLogReplication", &["Truncate"]),
    ("grpc.health.v1.Health", &["Check"]),
];

/// The service whose methods two types of the data server share out: each answers `Unimplemented`
/// to those that it leaves out.
const SPLIT: &str = "replication.OxiaCoordination";

/// The requests that the shard decodes itself: their handlers get the bytes of
/// the wire.
const RAW: [&str; 2] = [".replication.Append", ".replication.SnapshotChunk"];

/// The requests that their handlers keep, and so get as owned messages. They
/// get the others as views.
const OWNED: [&str; 2] = [
    ".io.oxia.proto.v1.ShardAssignments",
    ".io.oxia.proto.v1.WriteRequest",
];

/// The files of googleapis that the data server uses: the details of a gRPC
/// status, which grpc-go sends in `grpc-status-details-bin`. Copied from
/// github.com/googleapis/googleapis at ebd1d23ac613b177828dad42ad8dfb13ba498279,
/// the last commit that changed them.
const GOOGLEAPIS: [&str; 2] = ["google/rpc/error_details.proto", "google/rpc/status.proto"];

/// The file of gRPC's own service of health checks, which grpc-go implements.
/// Copied from github.com/grpc/grpc-proto at
/// 2eb777aba6593c31e21f7f69a163486bdc793501, the last commit that changed it.
const GRPC_PROTO: [&str; 1] = ["grpc/health/v1/health.proto"];

/// The files of the data path, whose string fields are generated as bytes: the
/// same wire type, without the check that they are UTF-8, which Go doesn't do
/// either, so that a key can be any bytes. The coordinator's files keep their
/// strings: `metadata.proto`, whose documents are stored with protobuf's JSON
/// mapping, in which bytes are base64, and `admin.proto`, its service.
const STRINGS_AS_BYTES: [&str; 3] = ["client.proto", "replication.proto", "storage.proto"];

fn main() {
    let manifest_dir =
        PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("cargo sets CARGO_MANIFEST_DIR"));
    let proto_dir = manifest_dir.join("../../../common/proto");
    let googleapis_dir = manifest_dir.join("googleapis");
    let grpc_proto_dir = manifest_dir.join("grpc-proto");
    let dirs = [&proto_dir, &googleapis_dir, &grpc_proto_dir];
    // buffa watches only the descriptor set that it reads
    for dir in dirs {
        println!("cargo:rerun-if-changed={}", dir.display());
    }
    // protox has the files of google/protobuf that they import, which buffa
    // takes from buffa-types
    let files = FILES
        .iter()
        .chain([&COMPAT])
        .chain(&GOOGLEAPIS)
        .chain(&GRPC_PROTO);
    let mut descriptors =
        protox::compile(files, dirs).expect("protox compiles the files of the messages");
    for file in &mut descriptors.file {
        if STRINGS_AS_BYTES.contains(&file.name()) {
            file.message_type.iter_mut().for_each(strings_as_bytes);
        }
    }
    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("cargo sets OUT_DIR"));
    write_if_changed(
        &out_dir.join("services.rs"),
        generate_services(&descriptors.file).as_bytes(),
    );
    let path = out_dir.join("common_proto.binpb");
    write_if_changed(&path, &descriptors.encode_to_vec());
    buffa_build::Config::new()
        .descriptor_set(&path)
        .files(&FILES)
        .files(&GOOGLEAPIS)
        .files(&GRPC_PROTO)
        .generate_views(true)
        // As Go does: a field that this version doesn't know is kept, and
        // written back
        .preserve_unknown_fields(true)
        // The documents of the coordinator are stored with protobuf's JSON mapping
        .generate_json(true)
        // An owned oneof holds its message inline rather than in a box, which
        // is one allocation fewer to build or decode it. Views keep the box.
        .unbox_oneof()
        // A map field is a BTreeMap, not buffa's default HashMap, whose hasher
        // is seeded at random for each map: it encodes, and iterates, in the
        // order of its keys on every run, so that a seed of the simulation
        // replays
        .map_type(buffa_build::MapRepr::BTreeMap)
        .include_file("protos.rs")
        .compile()
        .expect("buffa generates the messages");
}

/// The server side of [`SERVICES`]: a trait for each, whose requests are
/// decoded, but for those of [`RAW`], and whose responses are the bytes that go
/// on the wire: the handlers encode some of them as they read them. And the client side of the
/// methods of [`CALLED`], whose messages are owned.
fn generate_services(files: &[FileDescriptorProto]) -> String {
    let mut code = String::from("use ::grpc_compio::service::CallType;");
    let mut methods = String::new();
    let modules: BTreeSet<_> = SERVICES.iter().map(|(_, module)| module).collect();
    for module in modules {
        write!(code, "pub mod {module} {{").expect("a String takes it");
        for (name, _) in SERVICES.iter().filter(|(_, of)| of == module) {
            let service = files.iter().find_map(|file| {
                let mut services = file.service.iter();
                let service = services
                    .find(|service| format!("{}.{}", file.package(), service.name()) == *name)?;
                Some((file.package(), service))
            });
            let (package, service) = service.unwrap_or_else(|| panic!("no service {name}"));
            let is_admin = service.name() == "OxiaAdmin";
            let served = service.method.iter();
            let served = served.map(|method| MethodOf::served(method, is_admin));
            let served = served.collect();
            let generated = CodeGenBuilder::new()
                .generate_default_stubs(*name == SPLIT)
                .generate_server(&ServiceOf::new(package, service, served), "super");
            write!(code, "{generated}").expect("a String takes it");
            for (_, called) in CALLED.iter().filter(|(of, _)| of == name) {
                let methods = service.method.iter();
                let called = methods.filter(|method| called.contains(&method.name()));
                let called = called.map(MethodOf::called).collect();
                let generated = CodeGenBuilder::new()
                    .build_transport(false)
                    .generate_client(&ServiceOf::new(package, service, called), "super");
                write!(code, "{generated}").expect("a String takes it");
            }
            for method in &service.method {
                let kind = match (method.client_streaming(), method.server_streaming()) {
                    (false, false) => "Unary",
                    (true, false) => "ClientStreaming",
                    (false, true) => "ServerStreaming",
                    (true, true) => "BidiStreaming",
                };
                write!(
                    methods,
                    "(\"/{name}/{}\", CallType::{kind}),",
                    method.name()
                )
                .expect("a String takes it");
            }
        }
        code.push('}');
    }
    write!(
        code,
        "pub const METHODS: &[(&str, CallType)] = &[{methods}];"
    )
    .expect("a String takes it");
    code
}

/// A service, for grpc-compio's generator.
struct ServiceOf {
    package: String,
    name: String,
    methods: Vec<MethodOf>,
}

impl ServiceOf {
    fn new(package: &str, service: &ServiceDescriptorProto, methods: Vec<MethodOf>) -> Self {
        ServiceOf {
            package: package.to_owned(),
            name: service.name().to_owned(),
            methods,
        }
    }
}

impl grpc_compio_build::Service for ServiceOf {
    type Comment = String;
    type Method = MethodOf;

    fn name(&self) -> &str {
        &self.name
    }

    fn package(&self) -> &str {
        &self.package
    }

    fn identifier(&self) -> &str {
        &self.name
    }

    fn methods(&self) -> &[MethodOf] {
        &self.methods
    }

    fn comment(&self) -> &[String] {
        &[]
    }
}

/// A method of a [`ServiceOf`].
struct MethodOf {
    name: String,
    identifier: String,
    codec: &'static str,
    request: TokenStream,
    response: TokenStream,
    client_streaming: bool,
    server_streaming: bool,
}

impl MethodOf {
    /// `method` as the server has it. The handlers of the admin service (`is_admin`) keep most of what their
    /// requests have, and get them owned.
    fn served(method: &MethodDescriptorProto, is_admin: bool) -> Self {
        let bytes = quote!(::bytes::Bytes);
        if RAW.contains(&method.input_type()) {
            return MethodOf::new(method, "crate::services::BytesCodec", bytes.clone(), bytes);
        }
        let message = path_of(method.input_type());
        let request = if is_admin || OWNED.contains(&method.input_type()) {
            message
        } else {
            quote!(crate::services::RequestView<#message>)
        };
        MethodOf::new(method, "crate::services::RequestCodec", request, bytes)
    }

    /// `method` as its client has it.
    fn called(method: &MethodDescriptorProto) -> Self {
        let request = path_of(method.input_type());
        let response = path_of(method.output_type());
        MethodOf::new(method, "crate::services::MessageCodec", request, response)
    }

    fn new(
        method: &MethodDescriptorProto,
        codec: &'static str,
        request: TokenStream,
        response: TokenStream,
    ) -> Self {
        MethodOf {
            name: snake_case(method.name()),
            identifier: method.name().to_owned(),
            codec,
            request,
            response,
            client_streaming: method.client_streaming(),
            server_streaming: method.server_streaming(),
        }
    }
}

/// The path of the message `name`, such as `.replication.NewTermRequest`.
fn path_of(name: &str) -> TokenStream {
    let path = format!("crate{}", name.replace('.', "::"));
    path.parse().expect("the path of a message")
}

impl grpc_compio_build::Method for MethodOf {
    type Comment = String;

    fn name(&self) -> &str {
        &self.name
    }

    fn identifier(&self) -> &str {
        &self.identifier
    }

    fn codec_path(&self) -> &'static str {
        self.codec
    }

    fn client_streaming(&self) -> bool {
        self.client_streaming
    }

    fn server_streaming(&self) -> bool {
        self.server_streaming
    }

    fn comment(&self) -> &[String] {
        &[]
    }

    fn request_response_name(&self, _: &str, _: bool) -> (TokenStream, TokenStream) {
        (self.request.clone(), self.response.clone())
    }
}

fn snake_case(name: &str) -> String {
    let mut snake = String::new();
    for c in name.chars() {
        if c.is_ascii_uppercase() && !snake.is_empty() {
            snake.push('_');
        }
        snake.push(c.to_ascii_lowercase());
    }
    snake
}

fn strings_as_bytes(message: &mut DescriptorProto) {
    // A map's key can't be bytes
    let is_map_entry = message.options.as_ref().is_some_and(|o| o.map_entry());
    if !is_map_entry {
        for field in &mut message.field {
            if field.r#type() == Type::String {
                field.set_type(Type::Bytes);
            }
        }
    }
    message.nested_type.iter_mut().for_each(strings_as_bytes);
}

/// Cargo runs this script again when the descriptor set is newer than its last
/// run: one written on every run would run it on every build.
fn write_if_changed(path: &Path, contents: &[u8]) {
    if fs::read(path).ok().as_deref() != Some(contents) {
        fs::write(path, contents).expect("OUT_DIR is writable");
    }
}
