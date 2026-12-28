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

/// A configuration that never changes comes from no file, and one that is read, from its own.
#[test]
fn test_coordinator_config_file() {
    let config = CoordinatorConfig::from(Config::default());
    assert_eq!(config.config(), &Config::default());
    assert!(config.file().is_none());

    let name = format!("oxia-coordinator-config-file-{}", std::process::id());
    let path = std::env::temp_dir().join(name);
    std::fs::write(&path, "metadata: { providerName: memory }\n").unwrap();
    let mut flags = Config::default();
    flags.metadata.name = "name-of-the-flags".to_owned();
    let config = CoordinatorConfig::read(&path, flags.clone());
    std::fs::remove_file(&path).unwrap();
    let config = config.unwrap();
    assert_eq!(config.config().metadata.provider_name, "memory");
    assert_eq!(config.config().metadata.name, "name-of-the-flags");
    let file = config.file().unwrap();
    assert_eq!((&file.path, &file.flags), (&path, &flags));
    CoordinatorConfig::read(&path, flags).unwrap_err();
}
