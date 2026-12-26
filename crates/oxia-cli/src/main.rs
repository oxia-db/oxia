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
use oxia_logging::{self as logging, configure_logger};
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

    /// Enable pprof profiler (not supported: accepted for compatibility)
    #[arg(long, global = true)]
    profile: bool,

    /// Bind address for pprof (not supported: accepted for compatibility)
    #[arg(long, global = true, default_value = "127.0.0.1:6060")]
    profile_bind_address: String,

    /// Print the version of oxia-rs
    #[arg(short = 'v', long)]
    version: bool,

    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Debug, Subcommand)]
enum Command {
    Version(version::Cmd),
    Server(Box<server::Cmd>),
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
/// clap reports. A compio that can't start, as when the process may open no more
/// files, panics with its error, which exits with 101: the macro has no other way.
#[compio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    configure_logger(cli.log_level, cli.log_json);
    match run(cli, || io::stdout().lock()).await {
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
async fn run<W: Write>(cli: Cli, out: impl FnOnce() -> W) -> io::Result<()> {
    match cli.command {
        Some(Command::Server(cmd)) => cmd.exec((!cli.log_json).then_some(out)).await,
        Some(Command::Standalone(cmd)) => cmd.exec((!cli.log_json).then_some(out)).await,
        Some(Command::Health(cmd)) => cmd.exec().await,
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
#[path = "test/main.rs"]
mod tests;
