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
fn test_data_server_config_file() {
    let config = DataServerConfig::from(Config::default());
    assert_eq!(config.config(), &Config::default());
    assert!(config.file().is_none());

    let path = std::env::temp_dir().join(format!("oxia-ds-config-file-{}", std::process::id()));
    std::fs::write(&path, "server: { cores: 3 }\n").unwrap();
    let mut flags = Config::default();
    flags.storage.wal.dir = PathBuf::from("wal-of-the-flags");
    let config = DataServerConfig::read(&path, flags.clone());
    std::fs::remove_file(&path).unwrap();
    let config = config.unwrap();
    assert_eq!(config.config().server.cores, 3);
    assert_eq!(config.config().storage.wal.dir, flags.storage.wal.dir);
    let file = config.file().unwrap();
    assert_eq!((&file.path, &file.flags), (&path, &flags));
}
