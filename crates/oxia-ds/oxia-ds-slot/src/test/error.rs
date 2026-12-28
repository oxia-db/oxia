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

use std::io;
use std::path::PathBuf;

use serde_json::Value;

use super::*;

#[test]
fn test_error_display() {
    let path = PathBuf::from("db/MANIFEST");
    let read = SlotError::ManifestReadFailed {
        path: path.clone(),
        source: roble::Error::Io(io::Error::other("disk")),
    };
    assert_eq!(read.to_string(), "failed to read db/MANIFEST: disk");
    let decode = SlotError::ManifestInvalid {
        path: path.clone(),
        source: serde_json::from_slice::<Value>(b"{").unwrap_err(),
    };
    assert_eq!(
        decode.to_string(),
        "failed to decode db/MANIFEST: EOF while parsing an object at line 1 column 1"
    );
    let write = SlotError::ManifestWriteFailed {
        path,
        source: roble::Error::Io(io::Error::other("disk")),
    };
    assert_eq!(write.to_string(), "failed to write db/MANIFEST: disk");
    let bind = SlotError::bind("public gRPC", "localhost:6648")(io::Error::other("taken"));
    let expected = "failed to start the public gRPC server on localhost:6648: taken";
    assert_eq!(bind.to_string(), expected);
}

#[test]
fn test_error_source() {
    let path = PathBuf::from("db/MANIFEST");
    let read = SlotError::ManifestReadFailed {
        path: path.clone(),
        source: roble::Error::Io(io::Error::other("disk")),
    };
    let decode = SlotError::ManifestInvalid {
        path: path.clone(),
        source: serde_json::from_slice::<Value>(b"{").unwrap_err(),
    };
    let write = SlotError::ManifestWriteFailed {
        path,
        source: roble::Error::Io(io::Error::other("disk")),
    };
    let other = SlotError::InstanceIdMismatch {
        id: "instance-2".to_owned(),
        bound: "instance-1".to_owned(),
    };
    let sources = [read, decode, write, SlotError::InstanceIdEmpty, other]
        .map(|error| std::error::Error::source(&error).map(ToString::to_string));
    assert_eq!(
        sources,
        [
            Some("disk".to_owned()),
            Some("EOF while parsing an object at line 1 column 1".to_owned()),
            Some("disk".to_owned()),
            None,
            None,
        ]
    );
}

/// The statuses that a call for a change ends with.
#[test]
fn test_error_status() {
    let status = Status::from(SlotError::ServerClosing);
    let protocol = ProtocolError::from_status(&status);
    assert_eq!(protocol, Some(ProtocolError::ResourceUnavailable));
    assert_eq!(status.message(), SlotError::ServerClosing.to_string());

    let status = Status::from(SlotError::InstanceIdEmpty);
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(status.message(), "instance id must not be empty");

    let status = Status::from(SlotError::InstanceIdMismatch {
        id: "instance-2".to_owned(),
        bound: "instance-1".to_owned(),
    });
    assert_eq!(status.code(), Code::Unknown);
    let message = r#"failed precondition: instance id "instance-2", bound to "instance-1""#;
    assert_eq!(status.message(), message);
}
