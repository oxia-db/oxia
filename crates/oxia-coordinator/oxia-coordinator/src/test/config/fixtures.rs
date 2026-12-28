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

use std::sync::atomic::{AtomicUsize, Ordering};
use std::{env, fs, process};

use crate::config::Config;
use crate::error::CoordinatorError;

/// Reads the configuration of a file that holds `yaml`, over the `flags`.
pub(in crate::config) fn read(yaml: &str, flags: Config) -> Result<Config, CoordinatorError> {
    static FILES: AtomicUsize = AtomicUsize::new(0);
    let file = FILES.fetch_add(1, Ordering::Relaxed);
    let name = format!("oxia-coordinator-config-{}-{file}.yaml", process::id());
    let path = env::temp_dir().join(name);
    fs::write(&path, yaml).unwrap();
    let config = Config::read(&path, flags);
    fs::remove_file(&path).unwrap();
    config
}
