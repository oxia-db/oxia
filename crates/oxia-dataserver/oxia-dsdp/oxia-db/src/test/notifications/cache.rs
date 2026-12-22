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
fn test_notifications_cache_read() {
    let mut cache = Cache::new(1);
    // Only the commits with notifications have a batch
    for offset in [1, 3, 4, 7] {
        add(&mut cache, offset, 10, offset as usize);
    }

    assert_eq!(read(&cache, 0), None);
    assert_eq!(read(&cache, 1), Some((vec![1, 3, 4, 7], 15)));
    assert_eq!(read(&cache, 2), Some((vec![3, 4, 7], 14)));
    assert_eq!(offsets(&cache, 7), Some(vec![7]));
}

#[test]
fn test_notifications_cache_read_limit() {
    let mut cache = Cache::new(0);
    for offset in 0..(MAX_READ_BATCHES + 10) as i64 {
        add(&mut cache, offset, 1, 1);
    }

    let (offsets, notifications) = read(&cache, 0).unwrap();
    assert_eq!(offsets.len(), MAX_READ_BATCHES);
    assert_eq!(notifications, MAX_READ_BATCHES);
    assert_eq!(offsets.last(), Some(&(MAX_READ_BATCHES as i64 - 1)));
}

#[test]
fn test_notifications_cache_drops_oldest_beyond_count() {
    let mut cache = Cache::new(0);
    let total = (MAX_BATCHES + 10) as i64;
    for offset in 0..total {
        add(&mut cache, offset, 1, 1);
    }
    assert_eq!(cache.batches.len(), MAX_BATCHES);

    // The reads from the dropped batches go to the store
    assert_eq!(read(&cache, 9), None);

    // Across the end of the ring
    let expected: Vec<i64> = (total - 20..total).collect();
    assert_eq!(offsets(&cache, total - 20), Some(expected));
}

#[test]
fn test_notifications_cache_drops_oldest_beyond_bytes() {
    let mut cache = Cache::new(0);
    for offset in 0..6 {
        add(&mut cache, offset, MAX_BYTES / 4, 1);
    }

    assert_eq!(read(&cache, 1), None);
    assert_eq!(offsets(&cache, 2), Some(vec![2, 3, 4, 5]));
    assert_eq!(cache.bytes.len(), MAX_BYTES);

    // A batch larger than the cache is not kept
    add(&mut cache, 6, MAX_BYTES + 1, 1);
    assert_eq!(read(&cache, 6), None);
    assert!(cache.bytes.is_empty());

    add(&mut cache, 7, 1, 1);
    assert_eq!(offsets(&cache, 7), Some(vec![7]));
}

#[test]
fn test_notifications_cache_drop_up_to() {
    let mut cache = Cache::new(0);
    for offset in [0, 2, 4, 6] {
        add(&mut cache, offset, 1, 1);
    }

    cache.drop_up_to(3);
    assert_eq!(read(&cache, 2), None);
    // There is no batch at 3: from there on, the cache still has them all
    assert_eq!(offsets(&cache, 3), Some(vec![4, 6]));
}

#[test]
fn test_notifications_cache_restart() {
    let mut cache = Cache::new(0);
    add(&mut cache, 0, 1, 1);
    add(&mut cache, 1, 1, 1);

    cache.restart(5);
    assert_eq!(read(&cache, 1), None);
    assert!(cache.batches.is_empty());
    assert!(cache.bytes.is_empty());

    add(&mut cache, 5, 1, 1);
    assert_eq!(offsets(&cache, 5), Some(vec![5]));
}

/// A read returns the bytes of each batch, whichever of the batches the cache
/// dropped to make room, and wherever its ring of bytes wraps around. Not in
/// the Go tests.
#[test]
fn test_notifications_cache_reads_the_bytes_of_each_batch() {
    let mut cache = Cache::new(0);
    let mut offset = 0;
    for round in 0..3 {
        for _ in 0..MAX_BATCHES {
            // Batches of sizes that don't divide the room of the cache
            add(&mut cache, offset, 1 + (offset as usize * 7919) % 3001, 1);
            offset += 1;
        }
        assert!(cache.bytes.len() <= MAX_BYTES, "{round}");
        let first = cache.batches[0].offset;
        assert_eq!(read(&cache, first - 1), None, "{round}");
        for start in (first..offset).step_by(37) {
            let expected: Vec<i64> = (start..offset).take(MAX_READ_BATCHES).collect();
            assert_eq!(offsets(&cache, start), Some(expected), "{round} {start}");
        }
    }
}

/// Caches a batch of `len` bytes at `offset`, which carries `notifications`
/// notifications. Its bytes depend on its offset (see [`pattern`]).
fn add(cache: &mut Cache, offset: i64, len: usize, notifications: usize) {
    cache.add(offset, &pattern(offset, len), notifications);
}

/// The bytes of a batch of `len` bytes at `offset`.
fn pattern(offset: i64, len: usize) -> Vec<u8> {
    (0..len).map(|i| (offset as usize + i) as u8).collect()
}

/// The offsets of the batches that a read from `start` returns, and the
/// number of their notifications, or `None` if the cache doesn't go back to
/// `start`. Each batch must have the bytes that [`add`] gave it.
fn read(cache: &Cache, start: i64) -> Option<(Vec<i64>, usize)> {
    let mut out = NotificationBatches::default();
    if !cache.read(start, &mut out) {
        assert!(out.is_empty());
        return None;
    }
    for (offset, bytes) in out.iter() {
        assert_eq!(bytes, pattern(offset, bytes.len()), "{offset}");
    }
    let offsets = out.iter().map(|(offset, _)| offset).collect();
    Some((offsets, out.notifications()))
}

/// The offsets of the batches that a read from `start` returns, as [`read`].
fn offsets(cache: &Cache, start: i64) -> Option<Vec<i64>> {
    read(cache, start).map(|(offsets, _)| offsets)
}
