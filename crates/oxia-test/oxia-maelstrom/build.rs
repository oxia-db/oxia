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

//! Generates the messages that the Maelstrom nodes exchange, with buffa, in
//! protobuf's JSON mapping: those of `replication.proto` and of `client.proto`
//! that it imports, compiled by protox. Their strings stay strings, which
//! oxia-proto makes bytes, as the mapping writes the two differently.

use std::env;
use std::path::PathBuf;

use protox::prost::Message;

const FILES: [&str; 2] = ["client.proto", "replication.proto"];

fn main() {
    let dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("cargo sets CARGO_MANIFEST_DIR"))
        .join("../../../common/proto");
    println!("cargo:rerun-if-changed={}", dir.display());
    let descriptors = protox::compile(FILES, [&dir]).expect("protox compiles the messages");
    let path =
        PathBuf::from(env::var("OUT_DIR").expect("cargo sets OUT_DIR")).join("maelstrom.binpb");
    std::fs::write(&path, descriptors.encode_to_vec()).expect("OUT_DIR is writable");
    buffa_build::Config::new()
        .descriptor_set(&path)
        .files(&FILES)
        .generate_views(false)
        .generate_json(true)
        .include_file("protos.rs")
        .compile()
        .expect("buffa generates the messages");
}
