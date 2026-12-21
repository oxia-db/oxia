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
#[path = "test/completion.rs"]
mod tests;
