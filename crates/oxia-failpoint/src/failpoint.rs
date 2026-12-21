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

#[cfg(any(test, feature = "test-util"))]
use std::any::Any;
#[cfg(any(test, feature = "test-util"))]
use std::cell::RefCell;
#[cfg(any(test, feature = "test-util"))]
use std::collections::BTreeMap;

#[cfg(any(test, feature = "test-util"))]
thread_local! {
    // The values of the points enabled on this thread, by name: a thread has
    // its own, so the tests that run in parallel don't see each other's
    // points, and a simulation runs its servers on its thread. Owner: the test
    // that enables a point and disables it. Borrowers: the code, which only
    // reads a value, through `point`.
    static POINTS: RefCell<BTreeMap<String, Box<dyn Any>>> = RefCell::default();
}

/// Sets the point `name` to `value` on this thread, as Go's `Enable`: the code
/// that reaches the point gets a clone of it.
#[cfg(any(test, feature = "test-util"))]
pub fn enable<T: 'static>(name: &str, value: T) {
    POINTS.with_borrow_mut(|points| points.insert(name.to_owned(), Box::new(value)));
}

/// Removes the value of the point `name` on this thread, as Go's `Disable`.
#[cfg(any(test, feature = "test-util"))]
pub fn disable(name: &str) {
    POINTS.with_borrow_mut(|points| points.remove(name));
}

/// The value of the point `name` on this thread, as Go's `Eval`: none if it
/// isn't enabled, or holds a value of another type.
#[cfg(any(test, feature = "test-util"))]
#[must_use]
pub fn eval<T: Clone + 'static>(name: &str) -> Option<T> {
    POINTS.with_borrow(|points| points.get(name)?.downcast_ref::<T>().cloned())
}

/// The value of the failpoint `name`: with the `test-util` feature, which only
/// dev-dependencies turn on, what the tests set on this thread; otherwise,
/// under `--cfg compio_sim`, the value forced for compio-sim's `buggify!` of
/// the same name, with probability 0, and in a release build `None`.
#[must_use]
pub fn point<T: Clone + 'static>(name: &'static str) -> Option<T> {
    #[cfg(any(test, feature = "test-util"))]
    let value = eval(name);
    #[cfg(not(any(test, feature = "test-util")))]
    let value = if compio_sim_buggify::buggify!(name = name, p = 0.0) {
        compio_sim_buggify::value(name)
    } else {
        None
    };
    value
}

/// The value of the failpoint `name`, an `Option<T>`, as [`point`] reads it.
///
/// ```
/// use std::io;
///
/// fn read_next() -> io::Result<Vec<u8>> {
///     if let Some(kind) = oxia_failpoint::failpoint!("reader.readNext") {
///         let kind: io::ErrorKind = kind;
///         return Err(kind.into());
///     }
///     Ok(Vec::new())
/// }
/// # assert!(read_next().is_ok());
/// ```
#[macro_export]
macro_rules! failpoint {
    ($name:expr) => {
        $crate::point($name)
    };
}

#[cfg(test)]
mod tests;
