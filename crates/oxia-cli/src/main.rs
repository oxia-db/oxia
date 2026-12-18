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

//! The `oxia-rs` binary (D14): the command line of the Rust implementation, which
//! gains each command of `oxia` as it is converted, with the same flags. The first
//! release renames it to `oxia`.
//!
//! This module is the root command and the flags that every command takes, as Go's
//! `cmd/main.go` and `cmd/root.go`. Its modules follow Go's `cmd`: one per command
//! (`version`, `completion`), and what commands share in `common`.

mod common;
mod completion;
mod server;
mod version;

use std::io::{self, Write};
use std::process::ExitCode;

use clap::{CommandFactory, Parser, Subcommand};
use tracing::Level;

use crate::common::version::Info;

#[derive(Debug, Parser)]
#[command(
    name = "oxia-rs",
    about = "Oxia, a scalable metadata store and coordination system",
    long_about = "Oxia is a scalable metadata store and coordination system for large-scale distributed systems.

This binary runs the Oxia services, and has the tools to read and write records, administer a
cluster, and inspect its storage. It is the Rust implementation, which has the commands that
have been converted so far.

Documentation: https://oxia-db.github.io/docs/what-is-oxia",
    disable_version_flag = true
)]
struct Cli {
    /// Set logging level [debug|info|warn|error]
    #[arg(short = 'l', long, global = true, default_value = "info", value_parser = parse_log_level)]
    log_level: Level,

    /// Print logs in JSON format
    #[arg(short = 'j', long, global = true)]
    log_json: bool,

    /// Print the version of oxia-rs
    #[arg(short = 'v', long)]
    version: bool,

    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Debug, Subcommand)]
enum Command {
    Version(version::Cmd),
    Server(server::Cmd),
    Completion(completion::Cmd),
}

fn parse_log_level(level: &str) -> Result<Level, String> {
    ["debug", "info", "warn", "error"]
        .iter()
        .find(|l| l.eq_ignore_ascii_case(level))
        .and_then(|l| l.parse().ok())
        .ok_or_else(|| {
            format!("unknown log level ({level}): use one of debug, info, warn or error")
        })
}

/// 0 when the command succeeds, 1 when it fails, and 2 on a usage error, which
/// clap reports.
fn main() -> ExitCode {
    let cli = Cli::parse();
    let logs = tracing_subscriber::fmt()
        .with_max_level(cli.log_level)
        .with_writer(io::stdout);
    if cli.log_json {
        logs.json().init();
    } else {
        logs.init();
    }
    // The data server logs from all its threads: stdout stays unlocked
    let result = match cli.command {
        Some(Command::Server(cmd)) => cmd.exec(),
        _ => {
            let mut out = io::stdout().lock();
            run(cli, &mut out).and_then(|()| out.flush())
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("Error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn run(cli: Cli, out: &mut impl Write) -> io::Result<()> {
    match cli.command {
        _ if cli.version => write!(out, "{}", Info::current()),
        Some(Command::Version(cmd)) => cmd.exec(out),
        Some(Command::Server(cmd)) => cmd.exec(),
        Some(Command::Completion(cmd)) => {
            cmd.exec(&mut Cli::command(), out);
            Ok(())
        }
        None => writeln!(out, "{}", Cli::command().render_long_help()),
    }
}

#[cfg(test)]
mod tests {
    use clap::error::ErrorKind;

    use super::*;

    fn parse(args: &[&str]) -> Result<Cli, clap::Error> {
        Cli::try_parse_from(std::iter::once("oxia-rs").chain(args.iter().copied()))
    }

    fn run_args(args: &[&str]) -> String {
        let mut out = Vec::new();
        run(parse(args).unwrap(), &mut out).unwrap();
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

    #[test]
    fn test_log_level_error_lists_the_levels() {
        assert_eq!(
            parse_log_level("verbose").unwrap_err(),
            "unknown log level (verbose): use one of debug, info, warn or error"
        );
    }

    #[test]
    fn test_root_prints_the_build() {
        let expected = Info::current().to_string();
        assert_eq!(run_args(&["--version"]), expected);
        assert_eq!(run_args(&["-v"]), expected);
    }

    #[test]
    fn test_root_without_command_prints_the_help() {
        assert!(run_args(&[]).contains("Usage: oxia-rs"));
    }

    #[test]
    fn test_root_rejects_unknown_command() {
        assert_eq!(
            parse(&["coordinator"]).unwrap_err().kind(),
            ErrorKind::InvalidSubcommand
        );
    }

    #[test]
    fn test_root_runs_the_commands() {
        assert_eq!(run_args(&["version"]), Info::current().to_string());
        assert!(run_args(&["completion", "bash"]).contains("oxia-rs"));
    }
}
