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

use super::*;

#[test]
fn test_enable_sets_the_value() {
    enable("point", Duration::from_secs(1));
    assert_eq!(eval::<Duration>("point"), Some(Duration::from_secs(1)));
    disable("point");
}

#[test]
fn test_disable_removes_the_value() {
    enable("point", Duration::from_secs(1));
    disable("point");
    assert_eq!(eval::<Duration>("point"), None);
}

#[test]
fn test_eval_without_value() {
    assert_eq!(eval::<Duration>("other"), None);
}

#[test]
fn test_eval_with_value_of_another_type() {
    enable("point", "1s");
    assert_eq!(eval::<Duration>("point"), None);
    disable("point");
}

#[test]
fn test_points_of_another_thread() {
    enable("point", 1);
    let other = std::thread::spawn(|| {
        enable("point", 2);
        eval::<i32>("point")
    })
    .join()
    .unwrap();
    assert_eq!(other, Some(2));
    assert_eq!(eval::<i32>("point"), Some(1));
    disable("point");
}

#[test]
fn test_failpoint_reads_the_value_in_a_test_build() {
    let read = || -> Option<u32> { crate::failpoint!("macro") };
    assert_eq!(read(), None);
    enable("macro", 7_u32);
    assert_eq!(read(), Some(7));
    disable("macro");
}
