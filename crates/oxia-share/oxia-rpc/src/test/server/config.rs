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

fn config(bind_address: &str, provider: &str, ca_file: &str) -> GrpcPortConfig {
    GrpcPortConfig {
        bind_address: bind_address.to_owned(),
        auth: AuthOptions {
            provider: provider.to_owned(),
            ..AuthOptions::default()
        },
        tls: TlsOptions {
            trusted_ca_file: ca_file.to_owned(),
            ..TlsOptions::default()
        },
    }
}

/// The keys that are set keep their value, the others take that of the other configuration.
#[test]
fn test_grpc_port_config_merge() {
    let mut merged = config("0.0.0.0:1", "", "");
    merged.merge(config("0.0.0.0:2", "oidc", "ca.crt"));
    assert_eq!(merged, config("0.0.0.0:1", "oidc", "ca.crt"));
    merged.merge(config("0.0.0.0:3", "other", "other.crt"));
    assert_eq!(merged, config("0.0.0.0:1", "oidc", "ca.crt"));
}

#[test]
fn test_grpc_port_config_fill_defaults() {
    let mut filled = GrpcPortConfig::default();
    filled.fill_defaults(6651);
    assert_eq!(filled, config("0.0.0.0:6651", "", ""));
    filled.fill_defaults(6649);
    assert_eq!(filled.bind_address, "0.0.0.0:6651");
}
