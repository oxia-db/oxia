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

//! Generates the messages of gRPC's interop tests, `grpc.testing`, with buffa,
//! compiled by protox, as oxia-proto generates Oxia's.

use std::env;
use std::path::PathBuf;

use protox::prost::Message;

/// The files of the test service, copied from github.com/grpc/grpc-proto at
/// 99135b19189588fcc787acb84cff27991787473d, the last commit that changed
/// them.
const FILES: [&str; 3] = [
    "grpc/testing/empty.proto",
    "grpc/testing/messages.proto",
    "grpc/testing/test.proto",
];

fn main() {
    let dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("cargo sets CARGO_MANIFEST_DIR"))
        .join("grpc-proto");
    println!("cargo:rerun-if-changed={}", dir.display());
    let descriptors = protox::compile(FILES, [&dir]).expect("protox compiles the test service");
    let path =
        PathBuf::from(env::var("OUT_DIR").expect("cargo sets OUT_DIR")).join("grpc_testing.binpb");
    std::fs::write(&path, descriptors.encode_to_vec()).expect("OUT_DIR is writable");
    buffa_build::Config::new()
        .descriptor_set(&path)
        .files(&FILES)
        .include_file("protos.rs")
        .compile()
        .expect("buffa generates the messages");
}
