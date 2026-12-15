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
    let cases: [(WalError, &str, bool); 15] = [
        (
            WalError::io("failed to open segment file", "wal/0.txnx", io_error()),
            "failed to open segment file wal/0.txnx: ",
            true,
        ),
        (
            WalError::OffsetOutOfRange {
                offset: 9,
                first: 10,
                last: 12,
            },
            "offset overflow: entry 9 isn't in the segment, from 10 to 12",
            false,
        ),
        (
            WalError::InvalidNextOffset {
                offset: 8,
                expected: 7,
            },
            "invalid next offset in wal: 8, where 7 is next",
            false,
        ),
        (
            WalError::SegmentFull { size: 100 },
            "wal segment full: no room for an entry of 100 bytes",
            false,
        ),
        (WalError::EmptyPayload, "empty payload", false),
        (
            WalError::Record {
                path: "wal/0.txnx".into(),
                offset: 3,
                error: codec::CodecError::EmptyPayload,
            },
            "read record failed in wal/0.txnx. entryOffset: 3: empty payload",
            true,
        ),
        (
            WalError::Recovery {
                path: "wal/0.txnx".into(),
                error: RecoveryError {
                    entry_offset: 2,
                    error: codec::CodecError::EmptyPayload,
                },
            },
            "failed to rebuild the index of segment file wal/0.txnx: entry 2: empty payload",
            true,
        ),
        (
            WalError::EmptySegment {
                path: "wal/0.txnx".into(),
            },
            "wal segment wal/0.txnx holds no entry",
            false,
        ),
        (
            WalError::SegmentNotFound { offset: 7 },
            "offset overflow: no wal segment holds entry 7",
            false,
        ),
        (
            WalError::InvalidSegmentName {
                path: "wal/x.txnx".into(),
            },
            "invalid wal segment file name wal/x.txnx",
            false,
        ),
        (
            WalError::Trimmed {
                offset: 3,
                first: 10,
            },
            "not found: entry 3 is before the first entry of the wal, 10",
            false,
        ),
        (WalError::ReaderClosed, "reader: already closed", false),
        (
            WalError::Decode {
                offset: 4,
                source: LogEntry::decode_from_slice(&[0xff]).unwrap_err(),
            },
            "failed to decode the wal entry 4: ",
            true,
        ),
        (
            WalError::FlushDatabase {
                source: "boom".into(),
            },
            "failed to flush the database: boom",
            true,
        ),
        (
            WalError::InvalidNamespace {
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
