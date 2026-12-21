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

use std::cmp::Ordering;

use super::*;

#[test]
fn test_compare_orders_a_level_bytewise() {
    assert_eq!(compare("a", "b"), Ordering::Less);
    assert_eq!(compare("a", "aa"), Ordering::Less);
    assert_eq!(compare("abc", "abc"), Ordering::Equal);
    assert_eq!(compare("b", "a"), Ordering::Greater);
}

#[test]
fn test_compare_orders_by_level_first() {
    assert_eq!(compare("zzz", "/a"), Ordering::Less);
    assert_eq!(compare("/zzz", "/a/a"), Ordering::Less);
    assert_eq!(compare("/a/b/c", "/b/a"), Ordering::Greater);
}

#[test]
fn test_compare_sorts_the_separator_above_every_byte() {
    // Both have two levels; `-` sorts below the encoded `/`
    assert_eq!(compare("/a-c/x", "/a/b"), Ordering::Less);
    assert_eq!(compare("/ab/x", "/a/b"), Ordering::Less);
    // Bytewise, `/` sorts below `b`
    assert_eq!("/a/b".cmp("/ab/x"), Ordering::Less);
}

#[test]
fn test_compare_counts_a_trailing_double_separator_once() {
    assert_eq!(level("a//"), 1);
    assert_eq!(level("a/"), 1);
    assert_eq!(compare("a/b", "a//"), Ordering::Less);
    assert_eq!(compare("a//", "a/b/c"), Ordering::Less);
}

#[test]
fn test_compare_sorts_internal_keys_last() {
    assert_eq!(compare("/a/b/c/d/e", "__oxia/x"), Ordering::Less);
    let deep = "/".repeat(40_000);
    assert_eq!(level(&deep), MAX_LEVEL);
    assert_eq!(compare(&deep, "__oxia/session/1"), Ordering::Less);
}

#[test]
fn test_in_range_includes_the_start_and_excludes_the_end() {
    assert!(in_range("/a/b", "/a/", "/a/~"));
    assert!(in_range("/a/", "/a/", "/a/~"));
    assert!(!in_range("/a/~", "/a/", "/a/~"));
    // A key of another level is outside the range of a level
    assert!(!in_range("/a", "/a/", "/a/~"));
    assert!(!in_range("/a/b/c", "/a/", "/a/~"));
}

#[test]
fn test_in_range_is_empty_when_the_end_is_not_after_the_start() {
    assert!(!in_range("b", "b", "a"));
    assert!(!in_range("b", "b", "b"));
}
