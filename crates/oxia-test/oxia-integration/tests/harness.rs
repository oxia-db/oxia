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

//! The tests of the harness itself (docs/rust/5-testing.md §5): what the
//! simulated build of the crates gives the scenarios, through their public
//! API.

#![cfg(compio_sim)]

use std::time::{Duration, Instant, SystemTime};

/// In a simulation, the clocks of std are those of the run, which its sleeps
/// move: the servers read them as they do in production.
#[test]
fn test_the_clocks_of_std_follow_the_simulation() {
    oxia_integration::test("test_the_clocks_of_std_follow_the_simulation", |_| async {
        let hour = Duration::from_secs(3600);
        let (instant, wall) = (Instant::now(), SystemTime::now());
        oxia_rt::sleep(hour).await;
        for elapsed in [instant.elapsed(), wall.elapsed().expect("it moves forward")] {
            assert!(
                elapsed >= hour && elapsed < hour + Duration::from_secs(1),
                "{elapsed:?}"
            );
        }
    });
}
