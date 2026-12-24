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

//! Why a configuration file couldn't be read.

use std::io;
use std::path::PathBuf;

/// Why a configuration file couldn't be read.
#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    /// The file couldn't be read.
    #[error("failed to read {}: {source}", path.display())]
    Read {
        /// The path of the file.
        path: PathBuf,
        /// What reading it failed with.
        #[source]
        source: io::Error,
    },
    /// The file isn't YAML, or has a value that its key can't take.
    #[error("failed to parse {} as YAML: {source}", path.display())]
    Parse {
        /// The path of the file.
        path: PathBuf,
        /// What parsing it failed with, boxed: it holds the place of the
        /// failure in the file, with an excerpt of it.
        #[source]
        source: Box<serde_saphyr::Error>,
    },
}
