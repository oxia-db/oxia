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

/// The case of Go's `TestFeatureFlagsOptionsIsAuthorityValidationEnabled`.
#[test]
fn test_feature_flags_options_is_authority_validation_enabled() {
    let config = |authority_validation| FeatureFlagsConfig {
        authority_validation,
    };
    // Unset, the authority is validated
    assert!(config(None).is_authority_validation_enabled());
    assert!(!config(Some(false)).is_authority_validation_enabled());
    assert!(config(Some(true)).is_authority_validation_enabled());
}
