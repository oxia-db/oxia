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
mod health;
mod server;
mod standalone;
mod version;

use std::io::{self, Write};
use std::process::ExitCode;

use clap::{CommandFactory, Parser, Subcommand};
use oxia_common::logging::{self, configure_logger};
use tracing::Level;

use crate::common::version::Info;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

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
    Standalone(standalone::Cmd),
    Completion(completion::Cmd),
    Health(health::Cmd),
}

fn parse_log_level(level: &str) -> Result<Level, String> {
    logging::parse_log_level(level).ok_or_else(|| {
        format!("unknown log level ({level}): use one of debug, info, warn or error")
    })
}

/// 0 when the command succeeds, 1 when it fails, and 2 on a usage error, which
/// clap reports.
fn main() -> ExitCode {
    let cli = Cli::parse();
    configure_logger(cli.log_level, cli.log_json);
    match run(cli, || io::stdout().lock()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("Error: {err}");
            ExitCode::FAILURE
        }
    }
}

/// Runs the command of `cli`, which prints to the output that `out` opens.
/// The data server and the standalone one print only their banner, before
/// they start: they log from all their threads, and stdout stays unlocked.
/// They print none when the logs are in JSON, since it would break their
/// parsing.
fn run<W: Write>(cli: Cli, out: impl FnOnce() -> W) -> io::Result<()> {
    match cli.command {
        Some(Command::Server(cmd)) => cmd.exec((!cli.log_json).then_some(out)),
        Some(Command::Standalone(cmd)) => cmd.exec((!cli.log_json).then_some(out)),
        Some(Command::Health(cmd)) => cmd.exec(),
        _ if cli.version => print(out, |out| write!(out, "{}", Info::current())),
        Some(Command::Version(cmd)) => print(out, |out| cmd.exec(out)),
        Some(Command::Completion(cmd)) => print(out, |out| {
            cmd.exec(&mut Cli::command(), out);
            Ok(())
        }),
        None => print(out, |out| {
            writeln!(out, "{}", Cli::command().render_long_help())
        }),
    }
}

fn print<W: Write>(
    out: impl FnOnce() -> W,
    write: impl FnOnce(&mut W) -> io::Result<()>,
) -> io::Result<()> {
    let mut out = out();
    write(&mut out)?;
    out.flush()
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
        run(parse(args).unwrap(), || &mut out).unwrap();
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

    /// The data server runs through `run` too: here it fails, as its
    /// configuration file is missing.
    #[test]
    fn test_root_runs_the_server_without_the_output() {
        let cli = parse(&["server", "--sconfig", "/nonexistent/oxia-rs.yaml"]).unwrap();
        let error = run(cli, Vec::new).unwrap_err();
        assert!(error.to_string().contains("oxia-rs.yaml"), "{error}");
    }
}
