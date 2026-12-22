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
fn test_jitter() {
    Runtime::block_on_compio(|runtime| async move {
        assert_eq!(
            jitter(&runtime, Duration::from_nanos(1), Duration::ZERO),
            Duration::from_nanos(1)
        );

        for _ in 0..100 {
            let interval = jitter(&runtime, Duration::from_secs(60), Duration::from_secs(15));
            assert!(interval >= Duration::from_secs(45), "{interval:?}");
            assert!(interval < Duration::from_secs(75), "{interval:?}");
        }
    })
    .expect("compio starts");
}
