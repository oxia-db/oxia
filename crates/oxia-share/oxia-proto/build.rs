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
//! building needs no `protoc`.

use std::path::{Path, PathBuf};
use std::{env, fs};

use protox::prost::Message;
use protox::prost_reflect::prost_types::DescriptorProto;
use protox::prost_reflect::prost_types::field_descriptor_proto::Type;

/// The files of `common/proto` that declare messages. `compat/client_grpc_sn.proto`
/// declares only a service, on the messages of `client.proto`, which the router
/// serves by its name.
const FILES: [&str; 5] = [
    "admin.proto",
    "client.proto",
    "metadata.proto",
    "replication.proto",
    "storage.proto",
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
    let files = FILES.iter().chain(&GOOGLEAPIS).chain(&GRPC_PROTO);
    let mut descriptors =
        protox::compile(files, dirs).expect("protox compiles the files of the messages");
    for file in &mut descriptors.file {
        if STRINGS_AS_BYTES.contains(&file.name()) {
            file.message_type.iter_mut().for_each(strings_as_bytes);
        }
    }
    let path =
        PathBuf::from(env::var("OUT_DIR").expect("cargo sets OUT_DIR")).join("common_proto.binpb");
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
