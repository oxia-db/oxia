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

//! The `oxia-rs` binary, run as a process.

use std::process::{Command, Output};

fn oxia_rs(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_oxia-rs"))
        .args(args)
        .output()
        .unwrap()
}

fn stdout(out: &Output) -> String {
    String::from_utf8(out.stdout.clone()).unwrap()
}

#[test]
fn test_version() {
    for args in [&["version"][..], &["--version"], &["-j", "version"]] {
        let out = oxia_rs(args);
        assert!(out.status.success());
        assert!(stdout(&out).starts_with("oxia-rs version "));
    }
}

#[test]
fn test_help() {
    let out = oxia_rs(&["--help"]);
    assert!(out.status.success());
    assert!(stdout(&out).contains("Usage: oxia-rs"));
}

#[test]
fn test_usage_error() {
    let out = oxia_rs(&["coordinator"]);
    assert_eq!(out.status.code(), Some(2));
    assert!(
        String::from_utf8(out.stderr)
            .unwrap()
            .contains("unrecognized subcommand 'coordinator'")
    );
}

#[cfg(target_os = "linux")]
#[test]
fn test_write_error() {
    let full = std::fs::OpenOptions::new()
        .write(true)
        .open("/dev/full")
        .unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_oxia-rs"))
        .arg("version")
        .stdout(full)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(
        String::from_utf8(out.stderr)
            .unwrap()
            .starts_with("Error: ")
    );
}
