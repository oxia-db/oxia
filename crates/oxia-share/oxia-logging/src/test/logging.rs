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

use std::process::Command;
use std::thread;
use std::time::Duration;

use super::*;

#[test]
fn test_reconfigure_logger_dynamic_level_change() {
    if run_alone("test_reconfigure_logger_dynamic_level_change").is_some() {
        return;
    }
    configure_logger(Level::INFO, true);
    // One callsite, asked before and after the change, as Go's test asks the
    // logger that it derived before the change
    assert!(!debug_enabled());
    assert!(tracing::enabled!(Level::INFO));

    let changed = reconfigure_logger(&LogOptions {
        level: "debug".to_owned(),
    });
    assert!(changed);
    assert!(debug_enabled());
    assert!(thread::spawn(debug_enabled).join().unwrap());
}

/// A logger that isn't configured doesn't change. Not in the Go tests.
#[test]
fn test_reconfigure_logger_without_a_logger_returns_false() {
    if run_alone("test_reconfigure_logger_without_a_logger_returns_false").is_some() {
        return;
    }
    let changed = reconfigure_logger(&LogOptions {
        level: "debug".to_owned(),
    });
    assert!(!changed);
}

#[test]
fn test_reconfigure_logger_no_change_returns_false() {
    if run_alone("test_reconfigure_logger_no_change_returns_false").is_some() {
        return;
    }
    configure_logger(Level::INFO, true);

    let changed = reconfigure_logger(&LogOptions {
        level: "info".to_owned(),
    });
    assert!(!changed);
}

#[test]
fn test_configure_logger_without_json_applies_level() {
    if let Some(stdout) = run_alone("test_configure_logger_without_json_applies_level") {
        assert!(stdout.contains("a warning"), "{stdout}");
        assert!(!stdout.contains(JSON_WARNING), "{stdout}");
        return;
    }
    configure_logger(Level::WARN, false);
    assert!(!tracing::enabled!(Level::INFO));
    assert!(tracing::enabled!(Level::WARN));
    tracing::warn!("a warning");
}

/// A logger configured again keeps its format, and takes the new level. Not in
/// the Go tests, where each call makes a new logger.
#[test]
fn test_configure_logger_again_sets_only_the_level() {
    if let Some(stdout) = run_alone("test_configure_logger_again_sets_only_the_level") {
        assert!(stdout.contains(JSON_WARNING), "{stdout}");
        return;
    }
    configure_logger(Level::INFO, true);
    configure_logger(Level::WARN, false);
    assert!(!tracing::enabled!(Level::INFO));
    assert!(tracing::enabled!(Level::WARN));
    tracing::warn!("a warning");
}

/// Info leaves out the spans of the calls alone, and the level still changes
/// them as the server runs. Not in the Go tests.
#[test]
fn test_configure_logger_leaves_out_the_spans_of_the_calls_at_info() {
    if run_alone("test_configure_logger_leaves_out_the_spans_of_the_calls_at_info").is_some() {
        return;
    }
    let enabled = || {
        (
            !tracing::info_span!(target: CALL_SPANS, "grpc.server").is_disabled(),
            tracing::enabled!(target: CALL_SPANS, Level::WARN),
            tracing::enabled!(target: "grpc_compio::server", Level::INFO),
        )
    };
    configure_logger(Level::INFO, true);
    assert_eq!(enabled(), (false, true, true));
    for (level, expected) in [
        ("debug", (true, true, true)),
        ("info", (false, true, true)),
        ("error", (false, false, false)),
    ] {
        let level = level.to_owned();
        assert!(reconfigure_logger(&LogOptions { level }));
        assert_eq!(enabled(), expected);
    }
}

#[test]
fn test_configure_logger_writes_durations_with_their_unit() {
    if let Some(stdout) = run_alone("test_configure_logger_writes_durations_with_their_unit") {
        assert!(
            stdout.contains(r#""retry-after":"2.414989107s""#),
            "{stdout}"
        );
        assert!(stdout.contains(r#""attempt":3"#), "{stdout}");
        return;
    }
    configure_logger(Level::INFO, true);
    tracing::info!(
        "retry-after" = ?Duration::from_nanos(2_414_989_107),
        attempt = 3,
        "retrying"
    );
}

/// Not in the Go tests.
#[test]
fn test_parse_log_level() {
    assert_eq!(parse_log_level("Debug"), Ok(Level::DEBUG));
    assert_eq!(parse_log_level("info"), Ok(Level::INFO));
    assert_eq!(parse_log_level("WARN"), Ok(Level::WARN));
    assert_eq!(parse_log_level("error"), Ok(Level::ERROR));
    assert_eq!(
        parse_log_level("verbose").unwrap_err().to_string(),
        "unknown log level (verbose): use one of debug, info, warn or error"
    );
}

/// Whether the logger takes the logs at debug, asked from this one callsite.
fn debug_enabled() -> bool {
    tracing::enabled!(Level::DEBUG)
}

/// Runs the test `test` alone, in a process of its own, and returns what it
/// wrote there once it passed: the logger is the process's, and the other
/// tests of this binary would write to it. In that process, where the test
/// runs, `None`.
fn run_alone(test: &str) -> Option<String> {
    const CHILD: &str = "OXIA_TEST_CHILD";
    if std::env::var_os(CHILD).is_some() {
        return None;
    }
    let (_, module) = module_path!().split_once("::").unwrap();
    let name = format!("{module}::{test}");
    let output = Command::new(std::env::current_exe().unwrap())
        .args([name.as_str(), "--exact"])
        .env(CHILD, "1")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stdout}{stderr}");
    assert!(stdout.contains("1 passed"), "{stdout}{stderr}");
    Some(stdout)
}

/// The message of `tracing::warn!("a warning")` as the JSON logger writes it,
/// wherever its line starts: libtest writes the name of a test before it runs
/// when it runs one test at a time.
const JSON_WARNING: &str = r#""message":"a warning""#;
