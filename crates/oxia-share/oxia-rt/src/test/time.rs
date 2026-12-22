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
