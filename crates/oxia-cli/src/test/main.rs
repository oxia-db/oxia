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

use clap::error::ErrorKind;

use super::*;

fn parse(args: &[&str]) -> Result<Cli, clap::Error> {
    Cli::try_parse_from(std::iter::once("oxia-rs").chain(args.iter().copied()))
}

async fn run_args(args: &[&str]) -> String {
    let mut out = Vec::new();
    run(parse(args).unwrap(), &mut out).await.unwrap();
    String::from_utf8(out).unwrap()
}

#[test]
fn test_command_line_is_valid() {
    Cli::command().debug_assert();
}

#[test]
fn test_call_log_level_default() {
    let cli = parse(&[]).unwrap();
    assert_eq!(cli.log_level, Level::INFO);
    assert!(!cli.log_json);
}

#[test]
fn test_call_log_level() {
    for (flag, level) in [
        ("debug", Level::DEBUG),
        ("INFO", Level::INFO),
        ("Warn", Level::WARN),
        ("error", Level::ERROR),
    ] {
        assert_eq!(parse(&["-l", flag]).unwrap().log_level, level);
        assert_eq!(
            parse(&["version", "--log-level", flag]).unwrap().log_level,
            level
        );
    }
    assert_eq!(
        parse(&["-l", "junk"]).unwrap_err().kind(),
        ErrorKind::ValueValidation
    );
    assert!(parse(&["-j", "version"]).unwrap().log_json);
}

/// Every command takes the flags of Go's pprof server, which this binary
/// doesn't have.
#[test]
fn test_profile_flags() {
    let flags = ["--profile", "--profile-bind-address", "127.0.0.1:1"];
    for command in ["version", "coordinator", "server", "standalone", "health"] {
        assert!(parse(&[&flags[..], &[command]].concat()).is_ok());
        assert!(parse(&[&[command], &flags[..]].concat()).is_ok());
    }
}

#[test]
fn test_log_level_error_lists_the_levels() {
    let error = parse(&["-l", "verbose"]).unwrap_err().to_string();
    let expected = "unknown log level (verbose): use one of debug, info, warn or error";
    assert!(error.contains(expected), "{error}");
}

#[compio::test]
async fn test_root_prints_the_build() {
    let expected = Info::current().to_string();
    assert_eq!(run_args(&["--version"]).await, expected);
    assert_eq!(run_args(&["-v"]).await, expected);
}

#[compio::test]
async fn test_root_without_command_prints_the_help() {
    assert!(run_args(&[]).await.contains("Usage: oxia-rs"));
}

#[test]
fn test_root_rejects_unknown_command() {
    assert_eq!(
        parse(&["maelstrom"]).unwrap_err().kind(),
        ErrorKind::InvalidSubcommand
    );
}

#[compio::test]
async fn test_root_runs_the_commands() {
    assert_eq!(run_args(&["version"]).await, Info::current().to_string());
    assert!(run_args(&["completion", "bash"]).await.contains("oxia-rs"));
}

/// The data server runs through `run` too: here it fails, as its
/// configuration file is missing.
#[compio::test]
async fn test_root_runs_the_server_without_the_output() {
    let cli = parse(&["server", "--sconfig", "/nonexistent/oxia-rs.yaml"]).unwrap();
    let error = run(cli, &mut Vec::new()).await.unwrap_err();
    assert!(error.to_string().contains("oxia-rs.yaml"), "{error}");
}
