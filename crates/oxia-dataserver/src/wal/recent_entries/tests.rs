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
fn test_recent_entries_read() {
    let mut recent = RecentEntries::default();
    recent.push(5, b"a", 1, 2);
    recent.push(6, b"bb", 2, 3);

    let mut buf = Vec::new();
    assert_eq!(recent.read(4, &mut buf), None);
    assert_eq!(
        recent.read(6, &mut buf),
        Some(Crcs {
            previous_crc: 2,
            payload_crc: 3
        })
    );
    assert_eq!(buf, b"bb");
    assert!(recent.read(5, &mut buf).is_some());
    assert_eq!(buf, b"a");
    assert_eq!(recent.read(7, &mut buf), None);
}

#[test]
fn test_recent_entries_read_when_empty() {
    assert_eq!(RecentEntries::default().read(0, &mut Vec::new()), None);
}

#[test]
fn test_recent_entries_keep_the_last_entries() {
    let mut recent = RecentEntries::default();
    let count = MAX_ENTRIES as i64 + 10;
    for offset in 0..count {
        recent.push(offset, &offset.to_be_bytes(), 0, 0);
    }
    let mut buf = Vec::new();
    assert_eq!(recent.read(9, &mut buf), None);
    assert!(recent.read(10, &mut buf).is_some());
    assert_eq!(buf, 10i64.to_be_bytes());
    assert!(recent.read(count - 1, &mut buf).is_some());
    assert_eq!(recent.bytes, MAX_ENTRIES * 8);
}

#[test]
fn test_recent_entries_keep_their_bytes_bounded() {
    let mut recent = RecentEntries::default();
    let payload = vec![7; MAX_BYTES / 4];
    for offset in 0..6 {
        recent.push(offset, &payload, 0, 0);
    }
    let mut buf = Vec::new();
    assert_eq!(recent.read(1, &mut buf), None);
    assert!(recent.read(2, &mut buf).is_some());
    assert_eq!(recent.bytes, MAX_BYTES);

    recent.push(6, &vec![7; MAX_BYTES + 1], 0, 0);
    assert_eq!(recent.read(6, &mut buf), None);
    assert_eq!(recent.bytes, 0);
}

#[test]
fn test_recent_entries_restart_after_a_gap() {
    let mut recent = RecentEntries::default();
    recent.push(0, b"a", 0, 1);
    recent.push(5, b"b", 1, 2);
    let mut buf = Vec::new();
    assert_eq!(recent.read(0, &mut buf), None);
    assert!(recent.read(5, &mut buf).is_some());
    assert_eq!(recent.bytes, 1);
}

#[test]
fn test_recent_entries_truncate() {
    let mut recent = RecentEntries::default();
    for offset in 0..5 {
        recent.push(offset, b"ab", 0, 0);
    }
    recent.truncate(2);
    let mut buf = Vec::new();
    assert!(recent.read(2, &mut buf).is_some());
    assert_eq!(recent.read(3, &mut buf), None);
    assert_eq!(recent.bytes, 6);

    recent.push(3, b"c", 0, 0);
    assert!(recent.read(3, &mut buf).is_some());
    assert_eq!(buf, b"c");
    recent.truncate(-1);
    assert_eq!(recent.read(0, &mut buf), None);
    assert_eq!(recent.bytes, 0);
}

#[test]
fn test_recent_entries_clear() {
    let mut recent = RecentEntries::default();
    recent.push(0, b"a", 0, 0);
    recent.clear();
    assert_eq!(recent.read(0, &mut Vec::new()), None);
    assert_eq!(recent.bytes, 0);
}
