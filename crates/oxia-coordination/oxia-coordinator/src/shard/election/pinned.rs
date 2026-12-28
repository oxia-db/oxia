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

//! The check of the features that a term pins, once its members are fenced.

use buffa::EnumValue;
use oxia_proto::replication::Feature;

use crate::error::CoordinatorError;
use crate::feature::{missing, union};

#[cfg(test)]
#[path = "../../test/shard/election/pinned.rs"]
mod tests;

/// Whether an election can go on with the features that its term has `pinned`, as Go's
/// `checkNegotiatedFeatures`:
///
/// - `enabled` are those that the fenced members have enabled on the shard;
/// - `fenced` are those that all the fenced members of the ensemble support;
/// - `ensemble` are those that all the members support, by now: a handshake can end while the fence runs,
///   as when a coordinator starts, and a member supports none until its own.
pub(super) fn check_pinned(
    pinned: &[EnumValue<Feature>],
    enabled: &[EnumValue<Feature>],
    fenced: &[EnumValue<Feature>],
    ensemble: &[EnumValue<Feature>],
) -> Result<(), CoordinatorError> {
    // A member that lacks one would apply the entries in another way than the others, and nobody would
    // notice. The shard has no leader until that member is replaced, or upgraded
    let lacking = missing(&union(pinned, enabled), fenced);
    if !lacking.is_empty() {
        return Err(CoordinatorError::FeaturesUnsupported(lacking));
    }
    // An enabled feature is never disabled again: the next term pins it, even if a member that is down isn't
    // known to support it. That one is checked as it joins the term
    if !missing(enabled, pinned).is_empty() {
        return Err(CoordinatorError::FeaturesUnpinned(enabled.to_vec()));
    }
    // They would stay disabled until the next election otherwise
    let added = missing(ensemble, pinned);
    if !added.is_empty() {
        return Err(CoordinatorError::FeaturesAdded(added));
    }
    Ok(())
}
