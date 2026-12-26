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

//! Why a file can't be watched.

use std::path::PathBuf;

/// Why a file can't be watched.
#[derive(Debug, thiserror::Error)]
#[error("failed to watch {}: {source}", path.display())]
pub struct WatchError {
    /// The path of the file.
    pub(crate) path: PathBuf,
    /// Why its directory can't be watched.
    #[source]
    pub(crate) source: notify::Error,
}
