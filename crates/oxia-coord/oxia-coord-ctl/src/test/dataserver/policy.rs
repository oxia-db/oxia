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

use super::*;

#[test]
fn test_health_check_policy_default() {
    let policy = HealthCheckPolicy::default();
    assert_eq!(policy.interval, Duration::from_secs(2));
    assert_eq!(policy.timeout, Duration::from_secs(5));
    assert_eq!(policy.failure_threshold, 3);
    assert_eq!(policy.retry_interval, Duration::from_secs(10));
}

/// Go's first wait is from 5 s to 15 s, 10 s on average, and its longest are 60 s on average.
#[test]
fn test_retry_waits_are_as_long_as_those_of_go() {
    let policy = HealthCheckPolicy::default();
    let firsts: Vec<_> = (0..1000)
        .map(|_| policy.retry_waits().next().unwrap())
        .collect();
    let within = Duration::from_secs(5)..Duration::from_secs(15);
    assert!(firsts.iter().all(|wait| within.contains(wait)));
    let mean = firsts.iter().sum::<Duration>() / 1000;
    let expected = Duration::from_millis(9_500)..Duration::from_millis(10_500);
    assert!(expected.contains(&mean), "{mean:?}");

    let later = policy.retry_waits().skip(7).take(3);
    assert!(later.eq([Duration::from_secs(60); 3]));
}
