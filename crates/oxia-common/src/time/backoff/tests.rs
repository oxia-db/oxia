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

use oxia_runtime::{Simulation, dst};

use super::*;

#[test]
fn test_new_back_off_grows_up_to_the_max_interval() {
    dst::test(|runtime| async move {
        let mut interval = DEFAULT_INITIAL_INTERVAL;
        for wait in new_back_off(&runtime).take(30) {
            assert!(
                wait >= interval && wait <= interval * 2,
                "{wait:?} {interval:?}"
            );
            interval = interval.mul_f32(MULTIPLIER).min(MAX_INTERVAL);
        }
        assert_eq!(interval, MAX_INTERVAL);
    });
}

#[test]
fn test_new_back_off_never_ends() {
    dst::test(|runtime| async move {
        assert_eq!(new_back_off(&runtime).take(1000).count(), 1000);
    });
}

#[test]
fn test_new_back_off_with_initial_interval() {
    dst::test(|runtime| async move {
        let wait = new_back_off_with_initial_interval(&runtime, SLOW_INITIAL_INTERVAL)
            .next()
            .unwrap();
        assert!(wait >= SLOW_INITIAL_INTERVAL && wait <= SLOW_INITIAL_INTERVAL * 2);
    });
}

#[test]
fn test_new_back_off_replays_in_a_simulation() {
    let waits = || {
        let simulation = Simulation::new(7);
        new_back_off(&simulation.runtime())
            .take(10)
            .collect::<Vec<_>>()
    };
    assert_eq!(waits(), waits());
}

#[test]
fn test_new_accept_back_off_doubles_up_to_a_second() {
    let delays: Vec<Duration> = new_accept_back_off().take(12).collect();
    let millis = [5, 10, 20, 40, 80, 160, 320, 640, 1000, 1000, 1000, 1000];
    for (delay, millis) in delays.iter().zip(millis) {
        // backon doubles in f32 seconds: a few nanoseconds short of grpc-go's
        let grpc_go = Duration::from_millis(millis);
        assert!(
            delay.abs_diff(grpc_go) < Duration::from_micros(1),
            "{delays:?}"
        );
    }
    assert_eq!(delays[8..], [ACCEPT_MAX_DELAY; 4]);
}

#[test]
fn test_new_accept_back_off_never_ends() {
    let last = new_accept_back_off().take(10_000).last();
    assert_eq!(last, Some(ACCEPT_MAX_DELAY));
}
