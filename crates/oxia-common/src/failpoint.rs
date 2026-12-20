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

//! The registry of the failpoints, from `common/failpoint`: a name set to a
//! value, which the code reads at the point of that name, as Go's `Enable`,
//! `Disable` and `Eval`. A test enables a point to change what the code does
//! there, e.g. to hold back a step for a while.
//!
//! The registry is compiled in with the `failpoints` feature, which only the
//! tests enable, as Go compiles it out of the binaries built with
//! `disable_trap`. Without it, [`eval`] finds no value. A thread has its own
//! registry: the tests that run in parallel don't see each other's points,
//! and a simulation runs its servers on its thread.

#[cfg(feature = "failpoints")]
mod registry {
    use std::any::Any;
    use std::cell::RefCell;
    use std::collections::HashMap;

    thread_local! {
        static POINTS: RefCell<HashMap<String, Box<dyn Any>>> = RefCell::default();
    }

    /// Sets the point `name` to `value` on this thread, as Go's `Enable`.
    pub fn enable<T: 'static>(name: &str, value: T) {
        POINTS.with_borrow_mut(|points| points.insert(name.to_owned(), Box::new(value)));
    }

    /// Removes the value of the point `name` on this thread, as Go's
    /// `Disable`.
    pub fn disable(name: &str) {
        POINTS.with_borrow_mut(|points| points.remove(name));
    }

    /// The value of the point `name` on this thread, as Go's `Eval`: none if
    /// it isn't enabled, or holds a value of another type.
    #[must_use]
    pub fn eval<T: Clone + 'static>(name: &str) -> Option<T> {
        POINTS.with_borrow(|points| points.get(name)?.downcast_ref::<T>().cloned())
    }
}

#[cfg(feature = "failpoints")]
pub use registry::{disable, enable, eval};

/// The value of the point `name`: none, as the registry is compiled out.
#[cfg(not(feature = "failpoints"))]
pub fn eval<T>(_name: &str) -> Option<T> {
    None
}

#[cfg(all(test, feature = "failpoints"))]
mod tests;
