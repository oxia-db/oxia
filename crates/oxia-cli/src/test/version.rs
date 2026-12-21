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

use clap::Parser;
use clap::error::ErrorKind;

use super::*;

#[derive(Debug, Parser)]
struct Version {
    #[command(flatten)]
    cmd: Cmd,
}

fn parse(args: &[&str]) -> Result<Cmd, clap::Error> {
    Version::try_parse_from(std::iter::once("version").chain(args.iter().copied())).map(|v| v.cmd)
}

fn exec(args: &[&str]) -> String {
    let mut out = Vec::new();
    parse(args).unwrap().exec(&mut out).unwrap();
    String::from_utf8(out).unwrap()
}

#[test]
fn test_cmd_prints_text() {
    let expected = Info::current().to_string();
    assert_eq!(exec(&[]), expected);
    assert_eq!(exec(&["-o", "text"]), expected);
}

#[test]
fn test_cmd_prints_json() {
    let out = exec(&["--output", "json"]);
    assert!(out.ends_with("}\n"));
    let json: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(json, serde_json::to_value(Info::current()).unwrap());
}

#[test]
fn test_cmd_rejects_unknown_output() {
    assert_eq!(
        parse(&["-o", "yaml"]).unwrap_err().kind(),
        ErrorKind::InvalidValue
    );
}
