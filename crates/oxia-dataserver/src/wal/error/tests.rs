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

use std::error::Error as _;
use std::io;

use buffa::Message;
use oxia_proto::replication::LogEntry;

use super::*;
use crate::wal::codec::{self, RecoveryError};

#[test]
fn test_error_display() {
    let io_error = || roble::Error::Io(io::Error::other("boom"));
    let cases: [(Error, &str, bool); 15] = [
        (
            Error::io("failed to open segment file", "wal/0.txnx", io_error()),
            "failed to open segment file wal/0.txnx: ",
            true,
        ),
        (
            Error::OffsetOutOfRange {
                offset: 9,
                first: 10,
                last: 12,
            },
            "offset overflow: entry 9 isn't in the segment, from 10 to 12",
            false,
        ),
        (
            Error::InvalidNextOffset {
                offset: 8,
                expected: 7,
            },
            "invalid next offset in wal: 8, where 7 is next",
            false,
        ),
        (
            Error::SegmentFull { size: 100 },
            "wal segment full: no room for an entry of 100 bytes",
            false,
        ),
        (Error::EmptyPayload, "empty payload", false),
        (
            Error::Record {
                path: "wal/0.txnx".into(),
                offset: 3,
                error: codec::Error::EmptyPayload,
            },
            "read record failed in wal/0.txnx. entryOffset: 3: empty payload",
            true,
        ),
        (
            Error::Recovery {
                path: "wal/0.txnx".into(),
                error: RecoveryError {
                    entry_offset: 2,
                    error: codec::Error::EmptyPayload,
                },
            },
            "failed to rebuild the index of segment file wal/0.txnx: entry 2: empty payload",
            true,
        ),
        (
            Error::EmptySegment {
                path: "wal/0.txnx".into(),
            },
            "wal segment wal/0.txnx holds no entry",
            false,
        ),
        (
            Error::SegmentNotFound { offset: 7 },
            "offset overflow: no wal segment holds entry 7",
            false,
        ),
        (
            Error::InvalidSegmentName {
                path: "wal/x.txnx".into(),
            },
            "invalid wal segment file name wal/x.txnx",
            false,
        ),
        (
            Error::Trimmed {
                offset: 3,
                first: 10,
            },
            "not found: entry 3 is before the first entry of the wal, 10",
            false,
        ),
        (Error::ReaderClosed, "reader: already closed", false),
        (
            Error::Decode {
                offset: 4,
                source: LogEntry::decode_from_slice(&[0xff]).unwrap_err(),
            },
            "failed to decode the wal entry 4: ",
            true,
        ),
        (
            Error::FlushDatabase {
                source: "boom".into(),
            },
            "failed to flush the database: boom",
            true,
        ),
        (
            Error::InvalidNamespace {
                source: oxia_common::validation::validate_namespace("../x").unwrap_err(),
            },
            "namespace \"../x\" contains invalid path traversal sequence",
            true,
        ),
    ];
    for (error, message, has_source) in cases {
        assert!(error.to_string().starts_with(message), "{error}");
        assert_eq!(error.source().is_some(), has_source, "{error}");
    }
}
