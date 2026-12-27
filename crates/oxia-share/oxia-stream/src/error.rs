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

//! The error of the crate.

use oxia_error::{Code, Status};

/// The client of a call is gone: nothing more comes from it, and it takes no reply, as Go's
/// `context.Canceled`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("context canceled")]
pub struct ClientGone;

impl From<ClientGone> for Status {
    fn from(error: ClientGone) -> Self {
        Status::new(Code::Cancelled, error.to_string())
    }
}

#[cfg(test)]
#[path = "test/error.rs"]
mod tests;
