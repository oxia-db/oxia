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

use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::{env, fs, process};

use tracing::Dispatch;
use tracing::Level;
use tracing::subscriber::{DefaultGuard, NoSubscriber};

use crate::Config;
use crate::error::ConfigError;

/// Reads the configuration of a file that holds `yaml`, over the `flags`.
pub(crate) fn read(yaml: &str, flags: Config) -> Result<Config, ConfigError> {
    static FILES: AtomicUsize = AtomicUsize::new(0);
    let file = FILES.fetch_add(1, Ordering::Relaxed);
    let name = format!("oxia-coordinator-config-{}-{file}.yaml", process::id());
    let path = env::temp_dir().join(name);
    fs::write(&path, yaml).unwrap();
    let config = Config::read(&path, flags);
    fs::remove_file(&path).unwrap();
    config
}

/// What the thread of a test logs, instead of its output.
pub(crate) struct CapturedLogs {
    output: Output,
    _logger: DefaultGuard,
    /// tracing asks a subscriber once whether it wants a line, as long as it is the only one: another test,
    /// without any, could have the answer kept for this one.
    _other: Dispatch,
}

impl CapturedLogs {
    /// Of `level` and above.
    pub(crate) fn new(level: Level) -> Self {
        let other = Dispatch::new(NoSubscriber::default());
        let output = Output::default();
        let writer = output.clone();
        let logger = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_max_level(level)
            .with_writer(move || writer.clone())
            .finish();
        CapturedLogs {
            output,
            _logger: tracing::subscriber::set_default(logger),
            _other: other,
        }
    }

    /// The lines so far.
    pub(crate) fn lines(&self) -> Vec<String> {
        let output = self.output.0.lock().unwrap();
        let output = String::from_utf8_lossy(&output);
        output.lines().map(str::to_owned).collect()
    }
}

#[derive(Clone, Default)]
struct Output(Arc<Mutex<Vec<u8>>>);

impl io::Write for Output {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
