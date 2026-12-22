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

use std::pin::pin;
use std::sync::atomic::Ordering;
use std::task::Poll;

use super::fixtures::{REPLICATE, counting_waker, head, on_one_core_and_two, poll};

/// An end that waits again, from another task, is woken in that task.
#[test]
fn test_register_keeps_the_last_waker() {
    on_one_core_and_two(|cores| {
        let (caller, end) = cores.open(head(REPLICATE), None);
        let (first, first_waker) = counting_waker();
        let (second, second_waker) = counting_waker();
        let mut next = pin!(end.next());
        assert_eq!(poll(next.as_mut(), &first_waker), Poll::Pending);
        assert_eq!(poll(next.as_mut(), &second_waker), Poll::Pending);
        caller.half_close();
        cores.deliver();
        let counts = (
            first.load(Ordering::Relaxed),
            second.load(Ordering::Relaxed),
        );
        assert_eq!(counts, (0, 1));
    });
}
