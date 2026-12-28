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
use crate::shard::tests::fixtures::features;

/// The features that the term pins, against those that the members have enabled and support.
#[test]
fn test_check_pinned() {
    let checksum = features(&[Feature::FEATURE_DB_CHECKSUM]);
    let none = features(&[]);
    let is_unsupported =
        |result| matches!(result, Err(CoordinatorError::FeaturesUnsupported(f)) if f == checksum);

    check_pinned(&none, &none, &none, &none).unwrap();
    check_pinned(&checksum, &checksum, &checksum, &checksum).unwrap();
    // Another member isn't known to support it, and took no part
    check_pinned(&checksum, &checksum, &checksum, &none).unwrap();

    // A fenced member doesn't support a feature that another one has enabled, or that the term pins
    assert!(is_unsupported(check_pinned(&none, &checksum, &none, &none)));
    assert!(is_unsupported(check_pinned(&checksum, &none, &none, &none)));
    // Even if both are to be told, the enabled ones come first
    let unpinned = check_pinned(&none, &checksum, &checksum, &checksum);
    assert!(matches!(unpinned, Err(CoordinatorError::FeaturesUnpinned(f)) if f == checksum));
    let added = check_pinned(&none, &none, &checksum, &checksum);
    assert!(matches!(added, Err(CoordinatorError::FeaturesAdded(f)) if f == checksum));
}
