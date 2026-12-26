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

use oxia_db::tests::CapturedLogs;

use super::*;

/// The case of Go's `TestWALOptionsIsSyncEnabled`.
#[test]
fn test_wal_options_is_sync_enabled() {
    let config = |sync| WalConfig {
        sync,
        ..WalConfig::default()
    };
    // Unset, the WAL syncs its writes
    assert!(config(None).is_sync_enabled());
    assert!(!config(Some(false)).is_sync_enabled());
    assert!(config(Some(true)).is_sync_enabled());
}

/// The cache of the WAL can't have a negative size. Not in Go, which has no such key.
#[test]
fn test_wal_config_validate_rejects_a_negative_cache_size() {
    let config = |cache_size_mb| WalConfig {
        cache_size_mb,
        ..WalConfig::default()
    };
    assert!(config(0).validate().is_ok());
    let err = config(-1).validate().unwrap_err();
    assert!(
        matches!(
            err,
            DataServerError::InvalidWalCacheSize { cache_size_mb: -1 }
        ),
        "{err}"
    );
    assert_eq!(err.to_string(), "wal cacheSizeMB must be positive, got -1");
}

/// The keys of the log that the Rust server takes and ignores are logged
/// when they ask for another behaviour than its own: every write waits for the
/// disk, and a log trims a segment once it is applied. Not in Go.
#[test]
fn test_wal_config_warn_ignored() {
    let logs = CapturedLogs::new(tracing::Level::WARN);
    let mut wal = WalConfig::default();
    wal.warn_ignored();
    wal.sync = Some(true);
    wal.retention = Duration::from_secs(60 * 60);
    wal.warn_ignored();
    assert!(logs.lines("is ignored").is_empty());
    wal.sync = Some(false);
    wal.retention = Duration::from_secs(60);
    wal.warn_ignored();
    assert_eq!(logs.lines("storage.wal.sync is ignored").len(), 1);
    assert_eq!(logs.lines("storage.wal.retention is ignored").len(), 1);
    assert_eq!(logs.lines("is ignored").len(), 2);
}
