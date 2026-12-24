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

//! The features that the servers negotiate, from `oxiad/common/feature`: a
//! shard enables a feature once every replica supports it, so that new and old
//! nodes apply the same entries the same way during a rolling upgrade.
//!
//! Not ported yet: the negotiation of the features, by the coordinator.

use buffa::{EnumValue, Enumeration};
use oxia_proto::replication::Feature;

/// The features that this binary supports, as Go's `SupportedFeatures`.
///
/// The data server announces the whole list to the coordinator, in `Handshake`
/// and `GetInfo`. But the split's deferred filter, the advertisement of the
/// commit offset and the inclusive end of a range change no write of the
/// database, only the splits, the replication and the reads, which are not
/// ported yet: they have to be ported before a server runs.
pub const SUPPORTED: [Feature; 14] = [
    Feature::FEATURE_DB_CHECKSUM,
    Feature::FEATURE_SECONDARY_INDEX_NAME_VALIDATION,
    Feature::FEATURE_ORDERED_WRITES,
    Feature::FEATURE_EPHEMERAL_SECONDARY_INDEX_CLEANUP,
    Feature::FEATURE_SEQUENCE_LAST_KEY_SEPARATOR,
    Feature::FEATURE_EPHEMERAL_CLEANUP_NATURAL_SORTING,
    Feature::FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS,
    Feature::FEATURE_SEQUENCE_KEY_VALIDATION,
    Feature::FEATURE_SECONDARY_INDEX_SKIP_UNCHANGED,
    Feature::FEATURE_SPLIT_DEFERRED_FILTER,
    Feature::FEATURE_COMMIT_ADVERTISEMENT,
    Feature::FEATURE_RANGE_END_INCLUSIVE,
    Feature::FEATURE_SESSION_SHADOW_SKIP_SAME_SESSION,
    Feature::FEATURE_EXPECTED_VERSION_ID_NOT_EXISTS,
];

/// Whether this binary supports `feature`.
#[must_use]
pub fn is_supported(feature: EnumValue<Feature>) -> bool {
    supported(feature).is_some()
}

/// `feature`, if this binary supports it.
#[must_use]
pub fn supported(feature: EnumValue<Feature>) -> Option<Feature> {
    feature
        .as_known()
        .filter(|feature| SUPPORTED.contains(feature))
}

/// The features of `features` that this binary doesn't support, in their
/// order.
pub fn unsupported(
    features: impl IntoIterator<Item = EnumValue<Feature>>,
) -> Vec<EnumValue<Feature>> {
    features.into_iter().filter(|f| !is_supported(*f)).collect()
}

/// The features of `required` that `available` doesn't hold, in the order and
/// with the repetitions of `required`, as Go's `Missing`.
///
/// The data server checks with it that an ensemble or a follower supports
/// every feature that a shard needs: the result is empty when it does.
pub fn missing(
    required: impl IntoIterator<Item = EnumValue<Feature>>,
    available: &[EnumValue<Feature>],
) -> Vec<EnumValue<Feature>> {
    required
        .into_iter()
        .filter(|f| !available.contains(f))
        .collect()
}

/// A set of supported features, such as those that a shard enabled.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Features(u64);

impl Features {
    /// No feature.
    pub const NONE: Features = Features(0);

    /// Whether the set holds `feature`.
    #[must_use]
    pub fn contains(self, feature: Feature) -> bool {
        self.0 & bit(feature) != 0
    }

    /// Adds `feature`, which this binary supports, to the set.
    pub fn insert(&mut self, feature: Feature) {
        debug_assert!(SUPPORTED.contains(&feature), "{feature:?}");
        self.0 |= bit(feature);
    }

    /// The features of the set, in the order of their numbers.
    pub fn iter(self) -> impl Iterator<Item = Feature> {
        SUPPORTED.into_iter().filter(move |f| self.contains(*f))
    }
}

impl FromIterator<Feature> for Features {
    fn from_iter<I: IntoIterator<Item = Feature>>(features: I) -> Self {
        let mut set = Features::NONE;
        for feature in features {
            set.insert(feature);
        }
        set
    }
}

/// The bit of `feature` in a set: the supported features are numbered from 1
/// to 14.
fn bit(feature: Feature) -> u64 {
    1 << feature.to_i32()
}

#[cfg(any(test, feature = "test-util"))]
#[allow(
    missing_docs,
    missing_debug_implementations,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::must_use_candidate,
    clippy::return_self_not_must_use,
    clippy::new_without_default
)]
#[cfg_attr(
    not(test),
    allow(dead_code, unused_imports, clippy::all, clippy::pedantic)
)]
#[path = "test/feature.rs"]
pub mod tests;
