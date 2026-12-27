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

use std::path::PathBuf;

use super::*;

/// The directory of the logs isn't the one of the databases.
#[test]
fn test_storage_config_validate() {
    let mut config = StorageConfig::default();
    config.wal.dir = PathBuf::from("/tmp/shared");
    config.database.dir = PathBuf::from("/tmp/shared");

    let err = config.validate().unwrap_err();
    assert!(
        matches!(err, DataServerError::DirectoryConflict { .. }),
        "{err}"
    );
    config.database.dir = PathBuf::from("/tmp/other");
    assert!(config.validate().is_ok());
}
