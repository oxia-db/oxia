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

//! `oxia-rs completion`, which cobra adds to Go's root command.

use std::io::Write;

use clap::Args;
use clap_complete::Shell;

/// Generate the autocompletion script for the specified shell
#[derive(Debug, Args)]
pub(crate) struct Cmd {
    #[arg(value_enum)]
    shell: Shell,
}

impl Cmd {
    /// Writes the script that completes `root`, the whole command line.
    pub(crate) fn exec(&self, root: &mut clap::Command, out: &mut impl Write) {
        clap_complete::generate(self.shell, root, "oxia-rs", out);
    }
}

#[cfg(test)]
mod tests {
    use clap::error::ErrorKind;
    use clap::{CommandFactory, Parser};

    use super::*;

    #[derive(Debug, Parser)]
    #[command(name = "oxia-rs")]
    struct Completion {
        #[command(flatten)]
        cmd: Cmd,
    }

    fn parse(args: &[&str]) -> Result<Cmd, clap::Error> {
        Completion::try_parse_from(std::iter::once("oxia-rs").chain(args.iter().copied()))
            .map(|c| c.cmd)
    }

    #[test]
    fn test_cmd_writes_the_script_of_each_shell() {
        for shell in ["bash", "zsh", "fish", "powershell", "elvish"] {
            let mut out = Vec::new();
            parse(&[shell])
                .unwrap()
                .exec(&mut Completion::command(), &mut out);
            assert!(
                String::from_utf8(out).unwrap().contains("oxia-rs"),
                "{shell}"
            );
        }
    }

    #[test]
    fn test_cmd_rejects_unknown_shell() {
        assert_eq!(
            parse(&["tcsh"]).unwrap_err().kind(),
            ErrorKind::InvalidValue
        );
    }
}
