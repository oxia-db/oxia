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

use super::*;

/// What the admins act on is in the code; a coordinator that no longer leads answers as one that is about to.
#[test]
fn test_management_server_returns_metadata_errors() {
    let name = || "a".to_owned();
    let too_few = MetadataError::DataServersTooFew {
        namespace: name(),
        replication_factor: 2,
        data_servers: 1,
        configured: 3,
    };
    let left = MetadataError::DataServerLeft {
        name: name(),
        state: Default::default(),
    };
    let not_drained = MetadataError::DataServerNotDrained {
        name: name(),
        state: Default::default(),
    };
    let unavailable = || MetadataError::ProviderFailed("metadata unavailable".to_owned());
    for (error, code, message) in [
        (
            MetadataError::NamespaceExists(name()),
            Code::AlreadyExists,
            "namespace \"a\" already exists",
        ),
        (
            MetadataError::DataServerExists(name()),
            Code::AlreadyExists,
            "namespace \"a\" already exists",
        ),
        (left, Code::AlreadyExists, "namespace \"a\" already exists"),
        (
            MetadataError::NamespaceMissing(name()),
            Code::NotFound,
            "namespace \"a\" not found",
        ),
        (
            MetadataError::DataServerMissing(name()),
            Code::NotFound,
            "namespace \"a\" not found",
        ),
        (
            MetadataError::VersionOutdated(DocumentKind::Configuration),
            Code::Aborted,
            "failed to patch namespace \"a\" due to concurrent config update",
        ),
        (
            MetadataError::VersionOutdated(DocumentKind::Status),
            Code::Internal,
            "failed to patch namespace \"a\": the Status was stored by someone else",
        ),
        (
            too_few,
            Code::FailedPrecondition,
            "failed to patch namespace \"a\": namespace \"a\" has replicationFactor=2 but only 1 of the 3 configured servers take shards",
        ),
        (
            MetadataError::DataServerUnnamed(name()),
            Code::FailedPrecondition,
            "failed to patch namespace \"a\": data server \"a\" has no name",
        ),
        (
            not_drained,
            Code::FailedPrecondition,
            "failed to patch namespace \"a\": data server \"a\" is",
        ),
        (
            unavailable(),
            Code::Internal,
            "failed to patch namespace \"a\": metadata unavailable",
        ),
    ] {
        let status = complain("patch", "namespace \"a\"", &error);
        assert_eq!(status.code(), code, "{error}");
        assert!(status.message().starts_with(message), "{status}");
        assert_eq!(ProtocolError::from_status(&status), None, "{error}");
    }

    for error in [MetadataError::LeadershipLost, MetadataError::Closed] {
        let status = complain("patch", "namespace \"a\"", &error);
        let expected = Some(ProtocolError::NotInitialized);
        assert_eq!(ProtocolError::from_status(&status), expected);
    }
}
