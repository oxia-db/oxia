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

use std::time::Duration;

use oxia_rt::Runtime;
use tokio::sync::watch;
use tracing::Level;

use super::fixtures::{DataDir, options, ports, run};
use crate::{DataServer, Server};

/// The level of the logs, which is the process's, follows the options while the
/// server runs, and no longer once it has closed.
#[test]
fn test_server_watch_options_changes_the_level_of_the_logs() {
    let _ports = ports();
    let dir = DataDir::new("slots-options");
    let options = options(1, &dir);
    oxia_logging::configure_logger(Level::ERROR, false);
    run(async |runtime| {
        let (publish, watched) = watch::channel(options.clone());
        let publish_level = |level: &str| {
            let mut updated = options.clone();
            level.clone_into(&mut updated.observability.log.level);
            publish.send(updated).is_ok()
        };
        let mut server = Server::start(options.clone()).await.unwrap();
        server.watch_options(watched);
        assert!(!tracing::enabled!(Level::DEBUG));
        assert!(publish_level("debug"));
        eventually(&runtime, || tracing::enabled!(Level::DEBUG)).await;
        // The same one, written in another way, which the task sees before the
        // next change
        assert!(publish_level("DEBUG"));
        runtime.spawn(async {}).await;
        assert!(publish_level("error"));
        eventually(&runtime, || !tracing::enabled!(Level::DEBUG)).await;
        server.close().await.unwrap();
        // Its task ends once the runtime comes to it
        eventually(&runtime, || !publish_level("debug")).await;
        assert!(!tracing::enabled!(Level::DEBUG));

        // It runs on when no more changes can come
        let (publish, watched) = watch::channel(options.clone());
        let mut server = Server::start(options.clone()).await.unwrap();
        server.watch_options(watched);
        drop(publish);
        runtime.spawn(async {}).await;
        server.close().await.unwrap();
    });
}

async fn eventually(runtime: &Runtime, condition: impl Fn() -> bool) {
    for _ in 0..1000 {
        if condition() {
            return;
        }
        runtime.sleep(Duration::from_millis(10)).await;
    }
    panic!("the condition never held");
}

/// The options of the log that the Rust server takes and ignores are logged
/// when they ask for another behaviour than its own: every write waits for the
/// disk, and a log trims a segment once it is applied. Not in Go.
#[test]
fn test_server_warns_of_the_wal_options_it_ignores() {
    use crate::option::WalOptions;
    use crate::server::bootstrap::warn_ignored_wal_options;

    let captured = oxia_db::tests::Logs::default();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_writer({
            let captured = captured.clone();
            move || captured.clone()
        })
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        let mut wal = WalOptions::default();
        warn_ignored_wal_options(&wal);
        wal.sync = Some(true);
        wal.retention = oxia_config::Duration::from_secs(60 * 60);
        warn_ignored_wal_options(&wal);
        wal.sync = Some(false);
        wal.retention = oxia_config::Duration::from_secs(60);
        warn_ignored_wal_options(&wal);
    });
    let text = captured.text();
    assert!(text.contains("storage.wal.sync is ignored"), "{text}");
    assert!(text.contains("storage.wal.retention is ignored"), "{text}");
    assert_eq!(text.matches("is ignored").count(), 2, "{text}");
}

/// The logs cache their entries in the memory of `storage.wal.cacheSizeMB`,
/// of which each core keeps a part, or none when there is too little. Not in
/// Go.
#[test]
fn test_server_sizes_the_cache_of_the_logs() {
    use crate::option::WalOptions;
    use crate::server::bootstrap::{slot_buffer, wal_permits};

    let wal = WalOptions {
        cache_size_mb: 3,
        ..WalOptions::default()
    };
    let permits = wal_permits(&wal);
    assert_eq!(permits.memory_limit(), 3 << 20);
    let buffer = slot_buffer(&permits);
    assert!(permits.used() > 0);
    drop(buffer);

    let tiny = fanwal::Permits::new(1024);
    let _buffer = slot_buffer(&tiny);
    assert_eq!(tiny.used(), 0);
}
