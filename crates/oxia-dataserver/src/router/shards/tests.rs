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

use std::cell::Cell;

use super::*;

/// A shard is opened once, by the first call that opens it, and the calls
/// after get the same one.
#[test]
fn test_shards_get_or_open_opens_a_shard_once() {
    let opened = Rc::new(Cell::new(0));
    let shards = Shards::new({
        let opened = Rc::clone(&opened);
        move |shard| {
            opened.set(opened.get() + 1);
            shard
        }
    });
    assert!(shards.get(1).is_none());
    let first = shards.get_or_open(1);
    let second = shards.get_or_open(1);
    assert!(Rc::ptr_eq(&first, &second));
    assert_eq!(*first, 1);
    assert_eq!(opened.get(), 1);
    assert!(Rc::ptr_eq(&shards.get(1).unwrap(), &first));
    assert!(shards.get(2).is_none());
}

#[test]
fn test_shards_fmt_lists_the_running_shards() {
    let shards = Shards::new(|shard| shard);
    for shard in [3, 1, 2] {
        shards.get_or_open(shard);
    }
    assert_eq!(format!("{shards:?}"), "Shards { running: [1, 2, 3], .. }");
}
