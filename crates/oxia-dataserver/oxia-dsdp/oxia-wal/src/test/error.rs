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

use std::path::PathBuf;

use super::*;

#[test]
fn test_wal_error_messages_name_go_errors() {
    let path = PathBuf::from("wal");
    let cases = [
        (
            WalError::Corrupt {
                path: path.clone(),
                segment: 9,
                position: 12,
            },
            "data corrupted: wal segment 9 of wal at byte 12",
        ),
        (
            WalError::OffsetOutOfRange {
                offset: 7,
                first: 0,
                last: 5,
            },
            "offset overflow: entry 7 isn't in the wal, from 0 to 5",
        ),
        (
            WalError::InvalidNextOffset {
                offset: 3,
                expected: 2,
            },
            "invalid next offset in wal: 3, where 2 is next",
        ),
        (
            WalError::Failed { path: path.clone() },
            "an earlier write of the wal in wal failed: it must be opened again",
        ),
        (WalError::Closed, "the wal is closed"),
        (WalError::ReaderClosed, "reader: already closed"),
    ];
    for (error, message) in cases {
        assert_eq!(error.to_string(), message);
    }
}
