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

use std::hash::{BuildHasher, RandomState};

/// Random numbers from xoshiro256++, which its seed fixes. Not for cryptography.
pub(crate) struct Rng([u64; 4]);

impl Rng {
    /// The generator that `seed` starts. SplitMix64 spreads the seed over the state,
    /// as xoshiro's authors advise.
    pub(crate) fn new(seed: u64) -> Self {
        let mut x = seed;
        let mut next = || {
            x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let z = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            let z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        };
        Rng([next(), next(), next(), next()])
    }

    /// A generator seeded from the OS, through the random keys of the standard
    /// library's hash maps. In a simulation of compio-sim's, from the run's
    /// generator instead, so that its seed replays the numbers.
    pub(crate) fn from_os() -> Self {
        #[cfg(compio_sim)]
        if compio_sim::is_simulation() {
            return Rng::new(compio_sim::rand::u64());
        }
        Rng::new(RandomState::new().hash_one(0u8))
    }

    pub(crate) fn next_u64(&mut self) -> u64 {
        let s = &mut self.0;
        let result = s[0].wrapping_add(s[3]).rotate_left(23).wrapping_add(s[0]);
        let t = s[1] << 17;
        s[2] ^= s[0];
        s[3] ^= s[1];
        s[1] ^= s[2];
        s[0] ^= s[3];
        s[2] ^= t;
        s[3] = s[3].rotate_left(45);
        result
    }

    /// A number below `bound`, each as likely as the others, by Lemire's method.
    ///
    /// # Panics
    ///
    /// If `bound` is zero.
    pub(crate) fn below(&mut self, bound: u64) -> u64 {
        assert!(bound > 0, "the bound must be positive");
        // Products whose low half falls below this would make some results likelier
        // than others.
        let threshold = bound.wrapping_neg() % bound;
        loop {
            let product = u128::from(self.next_u64()) * u128::from(bound);
            if product as u64 >= threshold {
                return (product >> 64) as u64;
            }
        }
    }
}

#[cfg(test)]
#[path = "test/rng.rs"]
mod tests;
