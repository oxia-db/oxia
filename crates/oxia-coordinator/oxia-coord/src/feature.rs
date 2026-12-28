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

//! The negotiation of the features of the data servers, from `oxiad/common/feature`: a term pins those that
//! every member of the ensemble supports, so that old and new members apply its entries in the same way
//! during a rolling upgrade. What a data server does with a feature is in its own crates.

use buffa::EnumValue;
use oxia_proto::replication::Feature;

#[cfg(test)]
#[path = "test/feature.rs"]
mod tests;

/// Features, those that this version doesn't know included: a newer data server may support them, and the
/// coordinator only passes them on.
pub type Features = Vec<EnumValue<Feature>>;

/// The features that each one of `supported`, a set per data server, has, in the order of their numbers, as
/// Go's `Negotiate`.
#[must_use]
pub fn negotiate(supported: &[Features]) -> Features {
    let Some((first, others)) = supported.split_first() else {
        return Features::new();
    };
    let common = first.iter().copied().filter(|feature| {
        *feature != Feature::FEATURE_UNKNOWN && others.iter().all(|other| other.contains(feature))
    });
    union(&common.collect::<Features>(), &[])
}

/// The features of `required` that `available` doesn't have, in their order, as Go's `Missing`.
#[must_use]
pub fn missing(required: &[EnumValue<Feature>], available: &[EnumValue<Feature>]) -> Features {
    let missing = required
        .iter()
        .filter(|feature| !available.contains(feature));
    missing.copied().collect()
}

/// The features of `a` and of `b`, once each, in the order of their numbers, as Go's `Union`.
#[must_use]
pub fn union(a: &[EnumValue<Feature>], b: &[EnumValue<Feature>]) -> Features {
    let mut union = [a, b].concat();
    union.sort_unstable_by_key(EnumValue::to_i32);
    union.dedup();
    union
}
