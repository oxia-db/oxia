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

//! The statuses of the admin calls that fail, with Go's codes and texts.

use std::fmt::Display;

use oxia_error::{Code, ProtocolError, Status};
use oxia_coord_metadata::DocumentKind;
use oxia_coord_metadata::error::MetadataError;

#[cfg(test)]
#[path = "../test/handler/error.rs"]
mod tests;

/// The status of a call that failed to do `action`, such as `create`, to `subject`, such as
/// `namespace "a"`.
pub(super) fn complain(action: &str, subject: &str, error: &MetadataError) -> Status {
    match error {
        MetadataError::DataServerExists(_)
        | MetadataError::DataServerLeft { .. }
        | MetadataError::NamespaceExists(_) => {
            Status::new(Code::AlreadyExists, format!("{subject} already exists"))
        }
        MetadataError::DataServerMissing(_) | MetadataError::NamespaceMissing(_) => {
            not_found(subject)
        }
        MetadataError::VersionOutdated(DocumentKind::Configuration) => Status::new(
            Code::Aborted,
            format!("failed to {action} {subject} due to concurrent config update"),
        ),
        MetadataError::DataServersTooFew { .. }
        | MetadataError::DataServerNeeded { .. }
        | MetadataError::DataServerUnnamed(_)
        | MetadataError::DataServerNotDrained { .. } => refuse(action, subject, error),
        // Nothing has changed: the coordinator that leads next takes the call
        MetadataError::LeadershipLost | MetadataError::Closed => {
            ProtocolError::NotInitialized.into()
        }
        _ => Status::internal(format!("failed to {action} {subject}: {error}")),
    }
}

/// That of a call that the state of the cluster doesn't allow.
pub(super) fn refuse(action: &str, subject: &str, error: impl Display) -> Status {
    let message = format!("failed to {action} {subject}: {error}");
    Status::new(Code::FailedPrecondition, message)
}

pub(super) fn not_found(subject: &str) -> Status {
    Status::new(Code::NotFound, format!("{subject} not found"))
}
