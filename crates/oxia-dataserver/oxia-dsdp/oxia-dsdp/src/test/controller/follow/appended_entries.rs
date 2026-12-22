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
fn test_appended_entries_take() {
    let mut a = AppendedEntries::new();
    assert_misses(&mut a, 0, i64::MAX);

    add_entries(&mut a, 5, 9, 10);

    assert_misses(&mut a, 4, 5);

    assert_takes(&mut a, 5, 6);
    assert_misses(&mut a, 6, 7);

    assert_takes(&mut a, 8, 8);
    assert_misses(&mut a, 8, 9);

    assert_misses(&mut a, 10, i64::MAX);
    assert_eq!(a.bytes, 0);
}

#[test]
fn test_appended_entries_consecutive_only() {
    let mut a = AppendedEntries::new();
    add_entries(&mut a, 0, 1, 10);
    add_entries(&mut a, 3, 3, 10);
    assert_takes(&mut a, 0, 1);
    assert_misses(&mut a, 2, i64::MAX);

    add_entries(&mut a, 3, 4, 10);
    assert_takes(&mut a, 3, 4);
}

#[test]
fn test_appended_entries_max_entries() {
    let max = MAX_APPENDED_ENTRIES as i64;
    let mut a = AppendedEntries::new();
    add_entries(&mut a, 0, max, 10);
    assert_eq!(a.ring.len(), MAX_APPENDED_ENTRIES);

    assert_takes(&mut a, 0, 9);
    add_entries(&mut a, max + 1, max + 1, 10);
    assert_takes(&mut a, 10, max - 1);
    assert_misses(&mut a, max, i64::MAX);

    add_entries(&mut a, max + 2, max + 2, 10);
    assert_takes(&mut a, max + 2, max + 2);
}

#[test]
fn test_appended_entries_max_bytes() {
    let value_size = MAX_APPENDED_ENTRIES_BYTES / 4;
    let mut a = AppendedEntries::new();
    add_entries(&mut a, 0, 4, value_size);
    assert_eq!(a.ring.len(), 4);
    assert_eq!(a.bytes, MAX_APPENDED_ENTRIES_BYTES);

    assert_takes(&mut a, 0, 3);
    assert_misses(&mut a, 4, i64::MAX);
    assert_eq!(a.bytes, 0);

    add_entries(&mut a, 5, 5, MAX_APPENDED_ENTRIES_BYTES + 1);
    assert_misses(&mut a, 5, i64::MAX);
}

#[test]
fn test_appended_entries_clear() {
    let mut a = AppendedEntries::new();
    add_entries(&mut a, 0, 9, 10);
    a.clear();
    assert!(a.ring.is_empty());
    assert_eq!(a.bytes, 0);
    assert_misses(&mut a, 0, i64::MAX);

    add_entries(&mut a, 10, 11, 10);
    assert_takes(&mut a, 10, 11);
}

fn add_entries(a: &mut AppendedEntries, first_offset: i64, last_offset: i64, value_size: usize) {
    for offset in first_offset..=last_offset {
        let entry = LogEntry {
            term: 1,
            offset,
            value: vec![0; value_size],
            ..LogEntry::default()
        };
        a.add(entry, (offset as u32).into());
    }
}

fn assert_takes(a: &mut AppendedEntries, first_offset: i64, last_offset: i64) {
    for offset in first_offset..=last_offset {
        let (taken, _) = a.take(offset);
        let taken = taken.unwrap_or_else(|| panic!("take of offset {offset}"));
        assert_eq!(taken.entry.offset, offset);
        assert_eq!(taken.entry_crc.crc(), Some(offset as u32));
    }
}

fn assert_misses(a: &mut AppendedEntries, offset: i64, first_offset: i64) {
    let (taken, first) = a.take(offset);
    assert!(taken.is_none(), "take of offset {offset}");
    assert_eq!(
        first, first_offset,
        "first offset held at the take of offset {offset}"
    );
}
