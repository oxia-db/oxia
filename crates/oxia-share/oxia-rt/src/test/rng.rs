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

use super::Rng;

#[test]
fn test_rng_next_u64_matches_the_published_algorithms() {
    // SplitMix64 and xoshiro256++ as their authors publish them: a change of
    // algorithm would change every seed's run.
    let mut rng = Rng::new(0);
    let outputs = [rng.next_u64(), rng.next_u64(), rng.next_u64()];
    assert_eq!(
        outputs,
        [
            0x5317_5d61_490b_23df,
            0x61da_6f3d_c380_d507,
            0x5c0f_df91_ec9a_7bfc
        ]
    );
}

#[test]
fn test_rng_below_stays_below_its_bound() {
    let mut rng = Rng::new(1);
    // Just above 2^63, about half the draws are rejected and drawn again.
    for bound in [1, 2, 3, 7, 1000, (1 << 63) + 1, u64::MAX] {
        for _ in 0..1000 {
            assert!(rng.below(bound) < bound);
        }
    }
}

#[test]
#[should_panic(expected = "the bound must be positive")]
fn test_rng_below_rejects_a_bound_of_zero() {
    Rng::new(1).below(0);
}
