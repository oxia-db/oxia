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

/// The configuration refuses such a name before anyone asks for its provider, but in a build for the
/// simulation, which has no Kubernetes.
#[test]
fn test_configured_provider_that_is_missing() {
    let config = MetadataConfig {
        provider_name: "etcd".to_owned(),
        ..MetadataConfig::default()
    };
    let error = ConfiguredProvider::try_new(CancellationToken::new(), &config).unwrap_err();
    let expected = "this build has no metadata provider \"etcd\"";
    assert_eq!(error.to_string(), expected);
}
