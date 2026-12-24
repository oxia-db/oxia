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

//! Why a port can't be bound.

use std::io;

/// A port that can't be bound.
#[derive(Debug, thiserror::Error)]
#[error("failed to start the {name} server on {bind_address}: {source}")]
pub struct BindError {
    pub(crate) name: String,
    pub(crate) bind_address: String,
    pub(crate) source: io::Error,
}
