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

use std::time::Duration;

use oxia_rt::Runtime;

use super::*;

#[test]
fn a_promise_gives_the_value_of_its_resolver() {
    Runtime::block_on_compio(|runtime| async move {
        let (resolver, promise) = promise();
        runtime
            .spawn(async move {
                oxia_rt::sleep(Duration::from_millis(1)).await;
                resolver.resolve(7);
            })
            .detach();
        assert_eq!(promise.await, Ok(7));
    })
    .expect("compio starts");
}

#[test]
fn a_promise_breaks_without_its_resolver() {
    Runtime::block_on_compio(|_| async move {
        let (resolver, promise) = promise::<()>();
        drop(resolver);
        let broken = promise.await.unwrap_err();
        assert_eq!(
            broken.to_string(),
            "the promise is broken: its resolver is gone"
        );
    })
    .expect("compio starts");
}

#[test]
fn a_resolver_hears_that_its_promise_is_dropped() {
    Runtime::block_on_compio(|runtime| async move {
        let (mut resolver, promise) = promise::<i32>();
        let waited = oxia_rt::timeout(Duration::from_millis(1), resolver.abandoned()).await;
        assert!(waited.is_err(), "someone waits for the promise");

        runtime.spawn(async move { drop(promise) }).detach();
        resolver.abandoned().await;
        // And from then on
        resolver.abandoned().await;
        resolver.resolve(7);
    })
    .expect("compio starts");
}

#[test]
fn a_promise_that_no_one_waits_for_is_kept_all_the_same() {
    let (resolver, abandoned) = promise();
    drop(abandoned);
    resolver.resolve(7);
}

#[test]
fn a_promise_that_no_one_waits_for_gives_its_value_back() {
    let (resolver, abandoned) = promise();
    drop(abandoned);
    assert_eq!(resolver.try_resolve(7), Err(7));

    let (resolver, _promise) = promise();
    assert_eq!(resolver.try_resolve(7), Ok(()));
}
