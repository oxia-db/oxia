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

use std::future;

use compio::time::sleep;

#[cfg(not(target_env = "msvc"))]
use crate::allocation::allocated_bytes;
use crate::runtime::Runtime;

use super::*;

const TICK: Duration = Duration::from_millis(10);

#[test]
fn test_timeout_ends_its_future_or_returns_its_output() {
    Runtime::block_on_compio(|_| async {
        assert_eq!(timeout(TICK, future::pending::<()>()).await, Err(Elapsed));
        let late = async {
            sleep(TICK).await;
            7
        };
        assert_eq!(timeout(100 * TICK, late).await, Ok(7));
        // At the deadline too
        assert_eq!(timeout(Duration::ZERO, future::ready(7)).await, Ok(7));
    })
    .expect("compio starts");
}

/// A timeout whose future is ready at once allocates nothing (D39).
#[test]
#[cfg(not(target_env = "msvc"))]
fn test_timeout_does_not_allocate() {
    use std::task::{Context, Waker};

    Runtime::block_on_compio(|_| async {
        let (allocated, poll) = allocated_bytes(|| {
            let mut timeout = pin!(timeout(TICK, future::ready(7)));
            timeout
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
        });
        assert_eq!((allocated, poll), (0, Poll::Ready(Ok(7))));
    })
    .expect("compio starts");
}

#[test]
fn test_instant_sub_is_zero_for_a_later_instant() {
    let earlier = Instant::default();
    let later = earlier + Duration::from_secs(1);
    assert_eq!(later - earlier, Duration::from_secs(1));
    assert_eq!(earlier - later, Duration::ZERO);
}
