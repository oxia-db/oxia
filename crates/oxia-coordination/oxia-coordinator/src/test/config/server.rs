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

use super::super::tests::read;
use super::*;
use crate::config::Config;

#[test]
fn test_public_server_options_bind_address() {
    let yaml = "
server:
  public:
    bindAddress: coordinator.example.com:7000
metadata:
  providerName: memory
";

    let config = read(yaml, Config::default()).unwrap();

    let expected = "coordinator.example.com:7000";
    assert_eq!(config.server.public.bind_address, expected);
}

#[test]
fn test_server_options_unmarshal_yaml_accepts_deprecated_admin() {
    let yaml = "
server:
  admin:
    bindAddress: 127.0.0.1:7000
    tls:
      certFile: /certs/admin.pem
  internal:
    bindAddress: 127.0.0.1:7001
metadata:
  providerName: memory
";

    let config = read(yaml, Config::default()).unwrap();

    assert_eq!(config.server.public.bind_address, "127.0.0.1:7000");
    assert_eq!(config.server.public.tls.cert_file, "/certs/admin.pem");
    assert_eq!(config.server.internal.bind_address, "127.0.0.1:7001");
}

/// Go's `TestServerOptionsUnmarshalYAMLKeepsUnsetFields`: the flags keep what the file doesn't set.
#[test]
fn test_server_options_unmarshal_yaml_keeps_unset_fields() {
    let yaml = "
server:
  admin:
    bindAddress: 127.0.0.1:7000
metadata:
  providerName: memory
";
    let mut flags = Config::default();
    flags.server.public.bind_address = "127.0.0.1:7002".to_owned();
    flags.server.internal.bind_address = "127.0.0.1:7001".to_owned();

    let config = read(yaml, flags).unwrap();

    assert_eq!(config.server.public.bind_address, "127.0.0.1:7000");
    assert_eq!(config.server.internal.bind_address, "127.0.0.1:7001");
}

#[test]
fn test_server_options_unmarshal_yaml_rejects_public_and_admin() {
    let yaml = "
server:
  public:
    bindAddress: 127.0.0.1:7000
  admin:
    bindAddress: 127.0.0.1:7002
";

    let error = read(yaml, Config::default()).unwrap_err();

    let expected = "server.public and deprecated server.admin are both set";
    assert!(error.to_string().contains(expected), "{error}");
}

/// Go's `TestServerOptionsUnmarshalYAMLRejectsInvalidNode` and
/// `TestPublicServerOptionsUnmarshalYAMLRejectsInvalidNode`.
#[test]
fn test_server_options_unmarshal_yaml_rejects_invalid_node() {
    for yaml in ["server: [a, b]\n", "server:\n  public: [a, b]\n"] {
        let error = read(yaml, Config::default()).unwrap_err();
        assert!(
            matches!(error, CoordinatorError::FileInvalid(_)),
            "{yaml}: {error:?}"
        );
    }
}
