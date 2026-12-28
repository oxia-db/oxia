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

//! The tests of the offsets that a log watches.

use std::pin::pin;

use oxia_ds_db::tests::poll_now;

use crate::log::*;

#[test]
fn test_watched_offset_never_goes_back() {
    let offset = WatchedOffset::at(INVALID_OFFSET);
    let moves = [
        (INVALID_OFFSET, INVALID_OFFSET),
        (1, 1),
        (0, 1),
        (INVALID_OFFSET, 1),
        (2, 2),
    ];
    for (to, expected) in moves {
        offset.set(to);
        assert_eq!(offset.get(), expected, "{to}");
    }
    assert_eq!(WatchedOffset::at(7).get(), 7);
}

/// Whoever waits for an offset hears of it through any clone, once it is reached or passed.
#[test]
fn test_watched_offset_wakes_who_waits_for_it() {
    let offset = WatchedOffset::at(INVALID_OFFSET);
    let mut subscription = offset.subscribe();
    {
        let mut waiting = pin!(subscription.wait(1));
        for (to, is_reached) in [(INVALID_OFFSET, false), (0, false), (3, true)] {
            offset.clone().set(to);
            assert_eq!(poll_now(waiting.as_mut()).is_ready(), is_reached, "{to}");
        }
    }
    assert!(poll_now(pin!(subscription.wait(3))).is_ready());
    assert!(poll_now(pin!(subscription.wait(4))).is_pending());
}
