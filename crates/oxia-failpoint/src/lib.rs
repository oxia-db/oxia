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

//! The failpoints, as Go's `common/failpoint`: a named point in the code where
//! a test makes a call fail that can't otherwise fail, or holds a step until it
//! releases it, so that a race runs in one order.
//!
//! The code reads a point with [`failpoint!`](crate::failpoint!). With the
//! `test-util` feature, which only dev-dependencies turn on (the crates that
//! name points forward theirs to it), it reads the value that a test set on its
//! thread with `enable`. Without it, under `--cfg compio_sim` it is compio-sim's
//! `buggify!` of the same name, with probability 0, which a simulated scenario
//! may force, and in a release build it is `None`, as `disable_trap` compiles
//! the points out of Go's binaries.

mod failpoint;
mod hold;

pub use self::failpoint::point;
#[cfg(any(test, feature = "test-util"))]
pub use self::failpoint::{disable, enable, eval};
pub use self::hold::Hold;

// What failpoint! expands to under `--cfg compio_sim`, where the point is.
#[doc(hidden)]
pub use self::failpoint::__REGISTRY;
#[doc(hidden)]
pub use compio_sim_buggify::{buggify as __buggify, value as __value};
