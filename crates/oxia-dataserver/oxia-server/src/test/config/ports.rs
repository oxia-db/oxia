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
fn test_ports_config_cores() {
    assert_eq!(PortsConfig::default().cores(), default_cores());
    let config = PortsConfig {
        cores: 3,
        ..PortsConfig::default()
    };
    assert_eq!(config.cores().get(), 3);
}

#[test]
fn test_default_cores() {
    assert_eq!(default_cores().get(), num_cpus::get());
}
