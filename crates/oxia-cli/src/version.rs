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

//! `oxia-rs version`, as Go's `cmd/version`.

use std::io::{self, Write};

use clap::{Args, ValueEnum};

use crate::common::version::Info;

/// Print the version of oxia-rs
#[derive(Debug, Args)]
#[command(
    long_about = "Print the version of oxia-rs, with the commit, the Rust version and the platform it was built for.",
    after_help = "Examples:\n  oxia-rs version\n  oxia-rs version -o json"
)]
pub(crate) struct Cmd {
    /// Output format
    #[arg(short = 'o', long, value_enum, default_value_t = Output::Text)]
    output: Output,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum Output {
    Text,
    Json,
}

impl Cmd {
    pub(crate) fn exec(&self, out: &mut impl Write) -> io::Result<()> {
        let info = Info::current();
        match self.output {
            Output::Text => write!(out, "{info}"),
            Output::Json => {
                serde_json::to_writer_pretty(&mut *out, &info)?;
                writeln!(out)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;
    use clap::error::ErrorKind;

    use super::*;

    #[derive(Debug, Parser)]
    struct Version {
        #[command(flatten)]
        cmd: Cmd,
    }

    fn parse(args: &[&str]) -> Result<Cmd, clap::Error> {
        Version::try_parse_from(std::iter::once("version").chain(args.iter().copied()))
            .map(|v| v.cmd)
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
}
