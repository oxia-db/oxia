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

//! What a checker found wrong.

use std::fmt;

use super::history::OperationId;

/// The checker that found a violation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Checker {
    /// [`kv`](super::kv): records, puts, deletes and gets.
    Kv,
    /// [`ranges`](super::ranges): lists, range scans and ordered gets.
    Ranges,
    /// [`versioning`](super::versioning): conditional writes.
    Versioning,
    /// [`notifications`](super::notifications).
    Notifications,
    /// [`sessions`](super::sessions): ephemeral records.
    Sessions,
    /// [`sequences`](super::sequences).
    Sequences,
    /// [`secondary_index`](super::secondary_index).
    SecondaryIndex,
}

/// A rule of Oxia's contract that the history breaks: no order of its
/// unknown effects explains what the clients saw.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Violation {
    /// The checker that found it.
    pub checker: Checker,
    /// The key it is about, if one.
    pub key: Option<String>,
    /// The operations that show it.
    pub operations: Vec<OperationId>,
    /// What is wrong.
    pub message: String,
}

impl fmt::Display for Violation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{:?}", self.checker)?;
        if let Some(key) = &self.key {
            write!(formatter, " {key:?}")?;
        }
        write!(formatter, ": {}", self.message)?;
        if !self.operations.is_empty() {
            let ids: Vec<String> = self.operations.iter().map(|id| id.0.to_string()).collect();
            write!(formatter, " (operations {})", ids.join(", "))?;
        }
        Ok(())
    }
}
