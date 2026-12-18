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
fn test_auth_options_is_enabled() {
    let options = |enabled, provider: &str| AuthOptions {
        enabled,
        provider: provider.to_owned(),
        ..AuthOptions::default()
    };
    let cases = [
        ("zero value", options(None, ""), false),
        ("provider set", options(None, "oidc"), true),
        (
            "provider set overrides disabled",
            options(Some(false), "oidc"),
            true,
        ),
        ("enabled without provider", options(Some(true), ""), true),
        ("disabled without provider", options(Some(false), ""), false),
    ];
    for (name, options, expected) in cases {
        assert_eq!(options.is_enabled(), expected, "{name}");
    }
}
