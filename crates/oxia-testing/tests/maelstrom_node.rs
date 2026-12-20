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

//! Runs the binary of the node, as Maelstrom does.

#![allow(clippy::unwrap_used, reason = "tests and developer tools may panic")]

use std::io::Write;
use std::process::{Command, Stdio};

#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_oxia_maelstrom_rs_serves_until_input_ends() {
    let data_dir = std::env::temp_dir()
        .join("oxia-maelstrom")
        .join(std::process::id().to_string());
    let init = r#"{"src":"c0","dest":"n2","body":{"type":"init","msg_id":1,"node_id":"n2","node_ids":["n1","n2"]}}"#;

    let output = run(init);

    let _ = std::fs::remove_dir_all(&data_dir);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains(r#""type":"init_ok""#));
}

#[test]
fn test_oxia_maelstrom_rs_fails_on_a_malformed_message() {
    let output = run("not json");

    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("Failed to run the Maelstrom node"));
}

fn run(input: &str) -> std::process::Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_oxia-maelstrom-rs"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(input.as_bytes())
        .unwrap();
    child.wait_with_output().unwrap()
}
