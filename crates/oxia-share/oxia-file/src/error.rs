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

//! Why a directory couldn't be resolved.

use std::io;
use std::path::PathBuf;

/// Why a directory of a configuration can't be made absolute: the current directory can't be read.
#[derive(Debug, thiserror::Error)]
#[error("failed to resolve the directory {}: {source}", dir.display())]
pub struct ResolveDirError {
    /// The directory, as the configuration gives it.
    pub dir: PathBuf,
    /// Why the current directory can't be read.
    pub source: io::Error,
}
