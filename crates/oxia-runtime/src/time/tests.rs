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

use super::{Elapsed, Instant};

#[test]
fn test_instant_sub_is_zero_for_a_later_instant() {
    let earlier = Instant::default();
    let later = earlier + Duration::from_secs(1);
    assert_eq!(later - earlier, Duration::from_secs(1));
    assert_eq!(earlier - later, Duration::ZERO);
}

#[test]
fn test_elapsed_display() {
    assert_eq!(Elapsed.to_string(), "deadline elapsed");
}

/// In a simulation, an instant of std is the instant of the run that it is,
/// by its distance from now, before now or after.
#[cfg(compio_sim)]
#[test]
fn test_instant_from_std_in_a_simulation_counts_from_its_start() {
    crate::dst::test(|runtime| async move {
        runtime.sleep(Duration::from_secs(10)).await;
        let now = std::time::Instant::now();
        let past = Instant::from_std(now - Duration::from_secs(3));
        assert_eq!(runtime.now() - past, Duration::from_secs(3));
        let ahead = Instant::from_std(now + Duration::from_secs(2));
        assert_eq!(ahead - runtime.now(), Duration::from_secs(2));
    });
}

/// Outside a simulation, the runtime of a simulated build reads the clocks of
/// the system.
#[cfg(compio_sim)]
#[test]
fn test_runtime_outside_a_simulation_reads_the_system_clocks() {
    let runtime = crate::Runtime::compio();
    let before = Instant::from_std(std::time::Instant::now());
    assert!(runtime.now() >= before);
    assert!(runtime.system_time() > std::time::UNIX_EPOCH);
}
