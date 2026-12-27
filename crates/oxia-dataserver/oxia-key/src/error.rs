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

//! The error of the keys.

/// A name that Oxia can't use, of an encoder or of a namespace.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum KeyError {
    /// No encoder has this name.
    #[error("unknown encoder {0}")]
    UnknownEncoder(String),
    /// The namespace can't name a directory of the data directory.
    #[error("{}", invalid_namespace(.namespace, .reason))]
    InvalidNamespace {
        /// The namespace.
        namespace: String,
        /// Why, in the words of the Go errors, which say what the name collides
        /// with.
        reason: &'static str,
    },
}

/// The message of the Go errors, which don't quote an empty namespace.
fn invalid_namespace(namespace: &str, reason: &str) -> String {
    if namespace.is_empty() {
        return format!("namespace {reason}");
    }
    format!("namespace {namespace:?} {reason}")
}
