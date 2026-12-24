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

//! The limit of the files that the process has open.

use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

/// Raises the soft limit of open files to the hard one, as Go's runtime does
/// when a program starts. The usual soft limit, 1,024, is there for programs
/// that use `select(2)`, and a server keeps files open for each of its shards.
/// Call it before the server starts: io_uring takes the limit of an accept when
/// the accept starts.
///
/// As in Go, a failure doesn't stop the service, which keeps the limit that it
/// has.
pub(crate) fn raise_limit() {
    let limit = getrlimit(Resource::Nofile);
    // On macOS, the hard limit is often None, unlimited, which the soft one can
    // be too: the kernel applies its own bound, `kern.maxfilesperproc`
    let raised = Rlimit {
        current: limit.maximum,
        ..limit
    };
    if let Err(err) = setrlimit(Resource::Nofile, raised) {
        // coverage-ignore: Linux refuses it only once fs.nr_open is below the hard limit
        tracing::warn!(%err, ?limit, "Failed to raise the limit of open files");
    }
}

#[cfg(test)]
#[path = "../test/common/open_files.rs"]
mod tests;
