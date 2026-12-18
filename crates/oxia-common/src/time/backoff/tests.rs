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

use oxia_runtime::Simulation;

use super::*;

#[test]
fn test_back_off_next_back_off_grows_up_to_the_max_interval() {
    let simulation = Simulation::new(1);
    let mut back_off = BackOff::new(simulation.runtime());
    let mut interval = DEFAULT_INITIAL_INTERVAL.as_secs_f64();
    for _ in 0..30 {
        let next = back_off.next_back_off().as_secs_f64();
        assert!(
            next >= interval * 0.5 && next <= interval * 1.5,
            "{next} {interval}"
        );
        interval = (interval * MULTIPLIER).min(MAX_INTERVAL.as_secs_f64());
    }
    assert_eq!(back_off.current_interval, MAX_INTERVAL);
}

#[test]
fn test_back_off_reset() {
    let simulation = Simulation::new(1);
    let mut back_off = BackOff::with_initial_interval(simulation.runtime(), SLOW_INITIAL_INTERVAL);
    back_off.next_back_off();
    back_off.next_back_off();
    back_off.reset();
    assert_eq!(back_off.current_interval, SLOW_INITIAL_INTERVAL);
    let next = back_off.next_back_off();
    assert!(next >= SLOW_INITIAL_INTERVAL / 2 && next <= SLOW_INITIAL_INTERVAL * 3 / 2);
}
