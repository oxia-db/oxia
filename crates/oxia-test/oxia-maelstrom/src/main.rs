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

//! The node that Maelstrom runs for Oxia with Rust data servers, as Go's
//! `oxia-maelstrom`: `n1` runs Go's node, the coordinator, which it expects
//! as `oxia-maelstrom` beside its own binary, and the others a Rust data
//! server. It reads Maelstrom's messages on stdin, writes its own on stdout,
//! and logs on stderr.

use std::env;
use std::io::{self, BufReader};
use std::process::ExitCode;

use oxia_maelstrom::maelstrom::node;
use oxia_panic::exit_on_panic;

#[compio::main]
async fn main() -> ExitCode {
    exit_on_panic();
    tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(io::stderr)
        .init();
    let exe = env::current_exe().unwrap_or_default();
    let coordinator = exe.with_file_name("oxia-maelstrom");
    let data_dir = node::data_dir(&env::temp_dir());
    tracing::info!(data_dir = %data_dir.display(), "Starting Oxia in Maelstrom mode");
    match node::run(
        BufReader::new(io::stdin()),
        io::stdout(),
        &data_dir,
        &coordinator,
    )
    .await
    {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(%error, "Failed to run the Maelstrom node");
            ExitCode::FAILURE
        }
    }
}
