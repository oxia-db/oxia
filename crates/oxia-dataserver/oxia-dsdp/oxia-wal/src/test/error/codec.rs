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

#[test]
fn test_error_display() {
    let overflow = CodecError::Overflow { end: 20, len: 16 };
    assert_eq!(
        overflow.to_string(),
        "offset overflow: the record ends at 20, past the end of the buffer at 16"
    );
    assert_eq!(CodecError::EmptyPayload.to_string(), "empty payload");
    let corrupted = CodecError::Corrupted {
        stored: 0xa282_ead8,
        computed: 1,
    };
    assert_eq!(
        corrupted.to_string(),
        "data corrupted: stored CRC 0xa282ead8, computed 0x00000001"
    );
    assert_eq!(
        CodecError::EmptyIndex { len: 4 }.to_string(),
        "data corrupted: an index file of 4 bytes has no entries"
    );
    let recovery_error = RecoveryError {
        entry_offset: 12,
        error: overflow,
    };
    assert_eq!(
        recovery_error.to_string(),
        "entry 12: offset overflow: the record ends at 20, past the end of the buffer at 16"
    );
}
