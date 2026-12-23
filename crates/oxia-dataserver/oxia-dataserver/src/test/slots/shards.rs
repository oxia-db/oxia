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
use std::cell::{OnceCell, RefCell};
use std::rc::Rc;

use super::{Entry, Shards};
use crate::slots::tests::fixtures::{FakeShard, drop_call, run, serving, serving_and_closing};

fn shards(
    new_shard: impl Fn(i64, Entry<FakeShard>) -> FakeShard + 'static,
) -> Rc<Shards<FakeShard>> {
    Shards::new(Rc::<OnceCell<_>>::default(), Box::new(new_shard))
}

#[test]
fn test_shards_get_or_create_makes_a_shard_once() {
    let shards = shards(serving(drop_call));
    assert!(shards.get(3).is_none());
    let made = shards.get_or_create(3).unwrap();
    assert_eq!(made.id, 3);
    assert!(Rc::ptr_eq(&made, &shards.get_or_create(3).unwrap()));
    assert!(Rc::ptr_eq(&made, &shards.get(3).unwrap()));
    shards.get_or_create(1).unwrap();
    assert_eq!(format!("{shards:?}"), "Shards { running: [1, 3], .. }");
}

/// The shards close one at a time, by their ids, and the slot makes none
/// after.
#[test]
fn test_shards_close_closes_each_shard_in_turn() {
    run(|runtime| async move {
        let log = Rc::new(RefCell::new(Vec::new()));
        let shards = shards(serving_and_closing(drop_call, {
            let log = Rc::clone(&log);
            move |shard| {
                let (log, runtime) = (Rc::clone(&log), runtime.clone());
                Box::pin(async move {
                    log.borrow_mut().push(format!("closing {}", shard.id));
                    runtime.sleep(std::time::Duration::from_millis(1)).await;
                    log.borrow_mut().push(format!("closed {}", shard.id));
                })
            }
        }));
        for shard in [2, 1] {
            shards.get_or_create(shard).unwrap();
        }
        shards.close().await;
        let expected = ["closing 1", "closed 1", "closing 2", "closed 2"];
        assert_eq!(*log.borrow(), expected);
        assert!(shards.get(1).is_none());
        assert!(shards.get_or_create(1).is_none());
        shards.close().await;
        assert_eq!(log.borrow().len(), 4);
    });
}

/// A deletion counts, so that an answer older than it is asked again.
#[test]
fn test_entry_leave_takes_the_shard_off_its_slot() {
    run(|_| async move {
        let shards = shards(serving(drop_call));
        let shard = shards.get_or_create(3).unwrap();
        assert_eq!(shards.deleted(), 0);
        shard.entry.take().unwrap().leave().await;
        assert!(shards.get(3).is_none());
        assert_eq!(shards.deleted(), 1);
        let again = shards.get_or_create(3).unwrap();
        assert!(!Rc::ptr_eq(&shard, &again));
    });
}

#[test]
fn test_entry_leave_after_its_slot_has_stopped() {
    run(|_| async move {
        let shards = shards(serving(drop_call));
        let shard = shards.get_or_create(3).unwrap();
        drop(shards);
        shard.entry.take().unwrap().leave().await;
    });
}
