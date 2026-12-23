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

use oxia_rt::Runtime;

use super::*;

#[test]
fn test_new_back_off_grows_up_to_the_max_interval() {
    Runtime::block_on_compio(|runtime| async move {
        let mut interval = DEFAULT_INITIAL_INTERVAL;
        for wait in new_back_off(&runtime).take(30) {
            assert!(
                wait >= interval && wait <= interval * 2,
                "{wait:?} {interval:?}"
            );
            interval = interval.mul_f32(MULTIPLIER).min(MAX_INTERVAL);
        }
        assert_eq!(interval, MAX_INTERVAL);
    })
    .expect("compio starts");
}

#[test]
fn test_new_back_off_never_ends() {
    Runtime::block_on_compio(|runtime| async move {
        assert_eq!(new_back_off(&runtime).take(1000).count(), 1000);
    })
    .expect("compio starts");
}

#[test]
fn test_new_back_off_with_initial_interval() {
    Runtime::block_on_compio(|runtime| async move {
        let wait = new_back_off_with_initial_interval(&runtime, SLOW_INITIAL_INTERVAL)
            .next()
            .unwrap();
        assert!(wait >= SLOW_INITIAL_INTERVAL && wait <= SLOW_INITIAL_INTERVAL * 2);
    })
    .expect("compio starts");
}
