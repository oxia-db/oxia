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
fn test_namespace_notifications_enabled_or_default() {
    for (enabled, or_default) in [(None, true), (Some(true), true), (Some(false), false)] {
        let namespace = Namespace {
            notifications_enabled: enabled,
            ..Default::default()
        };
        assert_eq!(namespace.notifications_enabled_or_default(), or_default);
    }
}

#[test]
fn test_namespace_key_sorting_type() {
    for (name, key_sorting) in [
        ("", Some(KeySortingType::UNKNOWN)),
        ("unknown", Some(KeySortingType::UNKNOWN)),
        ("Natural", Some(KeySortingType::NATURAL)),
        ("HIERARCHICAL", Some(KeySortingType::HIERARCHICAL)),
        ("other", None),
    ] {
        let namespace = Namespace {
            key_sorting: name.to_owned(),
            ..Default::default()
        };
        assert_eq!(namespace.key_sorting_type(), key_sorting, "{name:?}");
    }
}
