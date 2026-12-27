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

const UNKNOWN: EnumValue<Feature> = EnumValue::Unknown(999);

#[test]
fn test_is_supported() {
    assert!(is_supported(Feature::FEATURE_DB_CHECKSUM.into()));
    assert!(!is_supported(Feature::FEATURE_UNKNOWN.into()));
    assert!(!is_supported(UNKNOWN));
}

#[test]
fn test_supported() {
    for feature in SUPPORTED {
        assert_eq!(supported(feature.into()), Some(feature));
    }
    assert_eq!(supported(Feature::FEATURE_UNKNOWN.into()), None);
    assert_eq!(supported(UNKNOWN), None);
}

#[test]
fn test_unsupported() {
    assert!(unsupported([]).is_empty());
    assert!(unsupported([Feature::FEATURE_DB_CHECKSUM.into()]).is_empty());
    assert_eq!(
        unsupported([Feature::FEATURE_DB_CHECKSUM.into(), UNKNOWN]),
        [UNKNOWN]
    );
}

#[test]
fn test_missing() {
    let checksum: EnumValue<Feature> = Feature::FEATURE_DB_CHECKSUM.into();
    assert!(missing([], &[]).is_empty());
    assert!(missing([], &[checksum]).is_empty());
    assert!(missing([checksum], &[checksum, UNKNOWN]).is_empty());
    assert_eq!(missing([checksum], &[]), [checksum]);
    assert_eq!(missing([checksum, UNKNOWN], &[checksum]), [UNKNOWN]);
}

/// Every supported feature has a bit of its own in a set, which keeps it in
/// the order of the feature numbers.
#[test]
fn test_features() {
    let mut features = Features::NONE;
    assert_eq!(features.iter().count(), 0);
    for (i, feature) in SUPPORTED.into_iter().enumerate().rev() {
        assert!(!features.contains(feature), "{feature:?}");
        features.insert(feature);
        assert!(features.contains(feature), "{feature:?}");
        assert_eq!(features.iter().collect::<Vec<_>>(), &SUPPORTED[i..]);
    }
    assert_eq!(SUPPORTED.into_iter().collect::<Features>(), features);
    assert!(!features.contains(Feature::FEATURE_UNKNOWN));
}
