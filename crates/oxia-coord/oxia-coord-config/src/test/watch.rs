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

use std::cell::RefCell;
use std::fs;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use oxia_logging::{LogOptions, configure_logger};
use oxia_tls::tests::TempDir;
use tracing::Level;

use super::*;
use crate::CoordinatorConfig;
use crate::tests::CapturedLogs;

/// The changes of the file are applied over the flags, one that came before the watch too. A version that is
/// refused is left out, and the same one, written in another way, is no change.
#[compio::test]
async fn test_watch_config() {
    let logs = CapturedLogs::new(Level::INFO);
    let dir = TempDir::new("coordinator-watch");
    let path = PathBuf::from(dir.path("coordinator.yaml"));
    let level = |level: &str| format!("observability: {{ log: {{ level: {level} }} }}\n");
    fs::write(&path, level("info")).unwrap();
    let mut flags = Config::default();
    flags.metadata.provider_name = "memory".to_owned();
    flags.metadata.name = "name-of-the-flags".to_owned();
    let config = CoordinatorConfig::read(&path, flags).unwrap();
    fs::write(&path, level("warn")).unwrap();

    let seen = RefCell::new(0);
    // Waits for the next line of the logs that has `text`
    let logged = async |text: &str| {
        let start = Instant::now();
        loop {
            let lines = logs.lines();
            let from = *seen.borrow();
            let mut next = lines.iter().skip(from);
            if let Some(next) = next.position(|line| line.contains(text)) {
                let at = from + next;
                seen.replace(at + 1);
                return lines[at].clone();
            }
            assert!(start.elapsed() < Duration::from_secs(10), "{lines:?}");
            oxia_rt::sleep(Duration::from_millis(5)).await;
        }
    };
    let ctx = CancellationToken::new();
    let file = config.file().unwrap().clone();
    let following = watch_config(ctx.clone(), file, config.config().clone());
    let following = oxia_rt::spawn(following);
    let changed = logged("configuration file has changed.").await;
    assert!(changed.contains("name-of-the-flags"), "{changed}");

    fs::write(&path, "server: [").unwrap();
    logged("parse updated configuration file failed").await;
    fs::write(&path, "server: { admin: {} }").unwrap();
    let refused = logged("parse updated configuration file failed").await;
    assert!(
        refused.contains("the key server.admin was removed"),
        "{refused}"
    );
    fs::write(&path, format!("# The same\n{}", level("warn"))).unwrap();
    // What can't change while it runs
    let restart = "metadata: { name: another }\n";
    oxia_rt::sleep(Duration::from_millis(300)).await;
    fs::write(&path, format!("{restart}{}", level("warn"))).unwrap();
    logged("configuration file has changed.").await;
    logged("apply only once the coordinator starts again").await;
    let lines = logs.lines();
    let changes = lines.iter().filter(|line| line.contains("has changed."));
    assert_eq!(changes.count(), 2, "{lines:?}");

    ctx.cancel();
    following.await.unwrap();
}

/// The level of the logs is the process's, which follows the file. No other test takes this one.
#[compio::test]
async fn test_watch_config_sets_the_level_of_the_logs() {
    configure_logger(Level::WARN, true);
    let logs = CapturedLogs::new(Level::INFO);
    let dir = TempDir::new("coordinator-watch-level");
    let path = PathBuf::from(dir.path("coordinator.yaml"));
    fs::write(&path, "metadata: { providerName: memory }\n").unwrap();
    let config = CoordinatorConfig::read(&path, Config::default()).unwrap();
    let level = "metadata: { providerName: memory }\nobservability: { log: { level: error } }\n";
    fs::write(&path, level).unwrap();

    let ctx = CancellationToken::new();
    let file = config.file().unwrap().clone();
    let following = watch_config(ctx.clone(), file, config.config().clone());
    let following = oxia_rt::spawn(following);
    let start = Instant::now();
    let is_set = |line: &String| line.contains("reconfigured log options");
    while !logs.lines().iter().any(is_set) {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "{:?}",
            logs.lines()
        );
        oxia_rt::sleep(Duration::from_millis(5)).await;
    }
    ctx.cancel();
    following.await.unwrap();
}

#[test]
fn test_needs_restart() {
    let config = Config::default();
    let mut current = config.clone();
    current.observability.log = LogOptions {
        level: "debug".to_owned(),
    };
    assert!(!needs_restart(&config, &current));
    current.server.public.bind_address = "127.0.0.1:1".to_owned();
    assert!(needs_restart(&config, &current));
}
