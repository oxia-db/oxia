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

const CHECKSUM: Feature = Feature::FEATURE_DB_CHECKSUM;
const VALIDATION: Feature = Feature::FEATURE_SECONDARY_INDEX_NAME_VALIDATION;

/// One that this version doesn't know.
const OTHER: EnumValue<Feature> = EnumValue::Unknown(999);

fn features(features: &[Feature]) -> Features {
    features.iter().copied().map(EnumValue::from).collect()
}

#[test]
fn test_missing() {
    let checksum = EnumValue::from(CHECKSUM);
    assert_eq!(missing(&[], &[]), Features::new());
    assert_eq!(missing(&[], &[checksum]), Features::new());
    assert_eq!(missing(&[checksum], &[checksum, OTHER]), Features::new());
    assert_eq!(missing(&[checksum], &[]), [checksum]);
    assert_eq!(missing(&[checksum, OTHER], &[checksum]), [OTHER]);
}

#[test]
fn test_union() {
    let checksum = EnumValue::from(CHECKSUM);
    assert_eq!(union(&[], &[]), Features::new());
    assert_eq!(
        union(&[OTHER, checksum], &[VALIDATION.into(), checksum]),
        [checksum, VALIDATION.into(), OTHER]
    );
}

#[test]
fn test_negotiate_empty_input() {
    assert_eq!(negotiate(&[]), Features::new());
}

#[test]
fn test_negotiate_single_node() {
    assert_eq!(negotiate(&[features(&[CHECKSUM])]), [CHECKSUM]);
}

/// Those that this version doesn't know too, in the order of their numbers.
#[test]
fn test_negotiate_all_nodes_support() {
    let supported = vec![OTHER, VALIDATION.into(), CHECKSUM.into()];
    let nodes = [
        supported.clone(),
        features(&[CHECKSUM, VALIDATION]),
        supported.clone(),
    ];
    assert_eq!(negotiate(&nodes), [CHECKSUM, VALIDATION]);
    let expected = [CHECKSUM.into(), VALIDATION.into(), OTHER];
    assert_eq!(negotiate(&[supported.clone(), supported]), expected);
}

/// A node that supports none, or whose features aren't known, whatever its place. Go's
/// `TestNegotiateNoCommonFeatures`, `TestNegotiateOldNodeWithNoFeatures`, `TestNegotiateNilNodeFeatures`
/// and `TestNegotiateMissingFeatureInfo` too.
#[test]
fn test_negotiate_partial_support() {
    let (supports, lacks) = (features(&[CHECKSUM]), Features::new());
    let nodes = [supports.clone(), supports.clone(), lacks.clone()];
    assert_eq!(negotiate(&nodes), Features::new());
    assert_eq!(
        negotiate(&[lacks, supports.clone(), supports]),
        Features::new()
    );
}

#[test]
fn test_negotiate_ignores_unknown_feature() {
    let supported = features(&[Feature::FEATURE_UNKNOWN, CHECKSUM]);
    assert_eq!(negotiate(&[supported.clone(), supported]), [CHECKSUM]);
}

#[test]
fn test_negotiate_handles_duplicates() {
    let nodes = [features(&[CHECKSUM, CHECKSUM]), features(&[CHECKSUM])];
    assert_eq!(negotiate(&nodes), [CHECKSUM]);
}

/// Go's `TestNegotiateMixedVersionsRollingUpgrade` too.
#[test]
fn test_negotiate_secondary_index_validation_requires_full_upgrade() {
    let current = features(&[CHECKSUM, VALIDATION]);
    let nodes = [current.clone(), current.clone(), features(&[CHECKSUM])];
    assert_eq!(negotiate(&nodes), [CHECKSUM]);
    let nodes = [current.clone(), current.clone(), current];
    assert_eq!(negotiate(&nodes), [CHECKSUM, VALIDATION]);
}
