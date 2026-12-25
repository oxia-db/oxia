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

//! Why a sequential put has no key.

use crate::error::DbError;

/// Why a sequential put has no key.
#[derive(Debug)]
pub(crate) enum SequenceError {
    /// The put expects a version of its key, which a sequential put can't.
    BadVersion,
    /// The put, or the last key of its sequence, gives no key: why.
    InvalidSequentialKey(&'static str),
    /// The store failed.
    Store(DbError),
}
