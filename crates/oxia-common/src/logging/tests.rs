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

use std::sync::Mutex;

use super::*;

/// The tests change the logger of the process: one at a time.
static TURN: Mutex<()> = Mutex::new(());

#[test]
fn test_reconfigure_logger_dynamic_level_change() {
    let _turn = TURN.lock().unwrap_or_else(PoisonError::into_inner);
    configure_logger(Level::INFO, true);
    assert!(!tracing::enabled!(Level::DEBUG));
    assert!(tracing::enabled!(Level::INFO));

    let changed = reconfigure_logger(&LogOptions {
        level: "debug".to_owned(),
    });
    assert!(changed);
    assert!(tracing::enabled!(Level::DEBUG));
    configure_logger(Level::INFO, true);
}

/// A logger that isn't configured doesn't change: in a process of its own,
/// where no test configured it.
#[test]
fn test_reconfigure_logger_without_a_logger_returns_false() {
    const CHILD: &str = "OXIA_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        let changed = reconfigure_logger(&LogOptions {
            level: "debug".to_owned(),
        });
        assert!(!changed);
        return;
    }
    let (_, module) = module_path!().split_once("::").unwrap();
    let name = format!("{module}::test_reconfigure_logger_without_a_logger_returns_false");
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([name.as_str(), "--exact"])
        .env(CHILD, "1")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}{stderr}");
    assert!(stdout.contains("1 passed"), "{stdout}{stderr}");
}

#[test]
fn test_reconfigure_logger_no_change_returns_false() {
    let _turn = TURN.lock().unwrap_or_else(PoisonError::into_inner);
    configure_logger(Level::INFO, true);

    let changed = reconfigure_logger(&LogOptions {
        level: "info".to_owned(),
    });
    assert!(!changed);
}

#[test]
fn test_configure_logger_without_json_applies_level() {
    let _turn = TURN.lock().unwrap_or_else(PoisonError::into_inner);
    configure_logger(Level::WARN, false);
    assert!(!tracing::enabled!(Level::INFO));
    assert!(tracing::enabled!(Level::WARN));
    configure_logger(Level::INFO, true);
}

/// Not in the Go tests.
#[test]
fn test_parse_log_level() {
    assert_eq!(parse_log_level("Debug"), Some(Level::DEBUG));
    assert_eq!(parse_log_level("info"), Some(Level::INFO));
    assert_eq!(parse_log_level("WARN"), Some(Level::WARN));
    assert_eq!(parse_log_level("error"), Some(Level::ERROR));
    assert_eq!(parse_log_level("verbose"), None);
}
