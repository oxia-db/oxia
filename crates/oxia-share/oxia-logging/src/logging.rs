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

//! The logger of the servers, from `oxiad/common/logging`: what they log, at
//! a level that a server changes while it runs, as its options change.
//!
//! Not ported yet: Go's format of the time of the logs, which is zerolog's.
//! A duration is written with its unit, as Go writes it.

use std::io::{self, IsTerminal};
use std::sync::{Mutex, OnceLock, PoisonError};

use tracing::Level;
use tracing_subscriber::filter::Targets;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{Registry, fmt, reload};

use crate::LogOptions;
use crate::error::UnknownLogLevel;

#[cfg(test)]
#[path = "test/logging.rs"]
mod tests;

/// The level of the logs when the options don't say, as Go's
/// `DefaultLogLevel`.
pub const DEFAULT_LOG_LEVEL: Level = Level::INFO;

/// Where grpc-compio opens the span of a call, at info.
const CALL_SPANS: &str = "grpc_compio::trace";

/// The logger of the process, once configured.
static LOGGER: OnceLock<Mutex<Logger>> = OnceLock::new();

struct Logger {
    /// The level of the logs, as Go's `LogLevel`.
    level: Level,
    handle: reload::Handle<Targets, Registry>,
}

/// Configures the logger of the process, as Go's `ConfigureLogger`: it logs
/// what is at `level` or above, to the standard output, as JSON if `json`.
/// The text has colors on a terminal only, where Go writes them to a file or a
/// pipe too, and none if `NO_COLOR` is set, as in Go.
///
/// The first call installs it, as the global subscriber of `tracing`; a later
/// one only sets its level, as [`reconfigure_logger`] does.
///
/// # Panics
///
/// If another global subscriber was installed before the first call.
pub fn configure_logger(level: Level, json: bool) {
    let mut configured = false;
    let logger = LOGGER.get_or_init(|| {
        configured = true;
        let (filter, handle) = reload::Layer::new(filter(level));
        let logs = tracing_subscriber::registry().with(filter);
        let mut format = fmt::layer().with_writer(io::stdout);
        // On by default, unless `NO_COLOR` is set
        if !io::stdout().is_terminal() {
            format.set_ansi(false);
        }
        if json {
            logs.with(format.json()).init();
        } else {
            logs.with(format).init();
        }
        Mutex::new(Logger { level, handle })
    });
    if !configured {
        set_level(
            &mut logger.lock().unwrap_or_else(PoisonError::into_inner),
            level,
        );
    }
}

/// Sets the level of the logger to the one of `options`, as Go's
/// `ReconfigureLogger`, which takes effect on every thread: an unknown level
/// is [`DEFAULT_LOG_LEVEL`]. Returns whether it changed. A logger that isn't
/// configured doesn't change.
pub fn reconfigure_logger(options: &LogOptions) -> bool {
    let expected = parse_log_level(&options.level).unwrap_or(DEFAULT_LOG_LEVEL);
    let Some(logger) = LOGGER.get() else {
        return false;
    };
    let mut logger = logger.lock().unwrap_or_else(PoisonError::into_inner);
    if logger.level == expected {
        return false;
    }
    set_level(&mut logger, expected);
    true
}

/// The level that `level` names, whatever its case, as Go's `ParseLogLevel`:
/// one of `debug`, `info`, `warn` and `error`.
///
/// # Errors
///
/// If it names none of them.
pub fn parse_log_level(level: &str) -> Result<Level, UnknownLogLevel> {
    [Level::DEBUG, Level::INFO, Level::WARN, Level::ERROR]
        .into_iter()
        .find(|known| known.as_str().eq_ignore_ascii_case(level))
        .ok_or_else(|| UnknownLogLevel(level.to_owned()))
}

fn set_level(logger: &mut Logger, level: Level) {
    logger.level = level;
    // Fails only once the subscriber is gone, which the global one never is
    let _ = logger.handle.reload(filter(level));
}

/// What is logged at `level`: what is at `level` or above.
///
/// Info leaves out the spans of the calls: the logger formats the fields of
/// each one, which shows in the CPU of small reads, while only a line that is
/// logged inside a span has them. Debug keeps them, to tell the calls apart.
fn filter(level: Level) -> Targets {
    let call_spans = if level == Level::INFO {
        Level::WARN
    } else {
        level
    };
    Targets::new()
        .with_default(level)
        .with_target(CALL_SPANS, call_spans)
}
