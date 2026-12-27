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

use tokio::sync::watch;
use tracing::Level;

use super::fixtures::{DataDir, bootstrap, config, ports, run};
use crate::config::Config;
use crate::{CancellationToken, DataServer, Server, ServerConfig};

/// What a server starts from shows its configuration, and that it has a coordinator.
#[test]
fn test_server_config_debug() {
    let debug = format!("{:?}", ServerConfig::new(Config::default()));
    assert!(
        debug.starts_with("ServerConfig { config: Config { "),
        "{debug}"
    );
    assert!(debug.ends_with(", standalone: None, .. }"), "{debug}");
}

/// The level of the logs, which is the process's, follows the configuration while the
/// server runs, and no longer once it has closed.
#[test]
fn test_server_config_with_changes_sets_the_level_of_the_logs() {
    let _ports = ports();
    let dir = DataDir::new("slots-config");
    let config = config(1, &dir);
    oxia_logging::configure_logger(Level::ERROR, false);
    run(async |runtime| {
        let (publish, watched) = watch::channel(config.clone());
        let publish_level = |level: &str| {
            let mut updated = config.clone();
            level.clone_into(&mut updated.observability.log.level);
            publish.send(updated).is_ok()
        };
        let watching = ServerConfig::new(config.clone()).with_changes(watched);
        let server = bootstrap(watching).await.unwrap();
        assert!(!tracing::enabled!(Level::DEBUG));
        assert!(publish_level("debug"));
        eventually(|| tracing::enabled!(Level::DEBUG)).await;
        // The same one, written in another way, which the server sees before the
        // next change
        assert!(publish_level("DEBUG"));
        runtime.spawn(async {}).await;
        assert!(publish_level("error"));
        eventually(|| !tracing::enabled!(Level::DEBUG)).await;
        server.close().await.unwrap();
        // Nothing takes them any more
        assert!(!publish_level("debug"));
        assert!(!tracing::enabled!(Level::DEBUG));

        // It runs on when no more changes can come
        let (publish, watched) = watch::channel(config.clone());
        let watching = ServerConfig::new(config.clone()).with_changes(watched);
        let ctx = CancellationToken::new();
        let server = Server::bootstrap(watching, ctx.clone()).await.unwrap();
        drop(publish);
        runtime.spawn(async {}).await;
        assert!(!ctx.is_cancelled());
        server.close().await.unwrap();
    });
}

async fn eventually(condition: impl Fn() -> bool) {
    for _ in 0..1000 {
        if condition() {
            return;
        }
        oxia_rt::sleep(Duration::from_millis(10)).await;
    }
    panic!("the condition never held");
}
