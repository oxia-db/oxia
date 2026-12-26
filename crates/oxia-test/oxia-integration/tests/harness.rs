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

use oxia_rt::Runtime;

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

/// In a simulation, an instant of std is the instant of the run that it is,
/// by its distance from now, before now or after.
#[test]
fn test_instant_from_std_in_a_simulation_counts_from_its_start() {
    oxia_integration::test(
        "test_instant_from_std_in_a_simulation_counts_from_its_start",
        |runtime| async move {
            runtime.sleep(Duration::from_secs(10)).await;
            let now = Instant::now();
            let past = oxia_rt::Instant::from_std(now - Duration::from_secs(3));
            assert_eq!(runtime.now() - past, Duration::from_secs(3));
            let ahead = oxia_rt::Instant::from_std(now + Duration::from_secs(2));
            assert_eq!(ahead - runtime.now(), Duration::from_secs(2));
        },
    );
}

/// Outside a simulation, the runtime of a simulated build reads the clocks of
/// the system.
#[test]
fn test_runtime_outside_a_simulation_reads_the_system_clocks() {
    let runtime = Runtime::compio();
    let before = oxia_rt::Instant::from_std(Instant::now());
    assert!(runtime.now() >= before);
    assert!(runtime.system_time() > std::time::UNIX_EPOCH);
}
