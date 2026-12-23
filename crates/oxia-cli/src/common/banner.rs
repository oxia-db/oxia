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

//! The banner that the services print when they start, as Go's
//! `cmd/common/banner`.

use std::io::Write;
use std::path::Path;

use oxia_config::MetricOptions;
use oxia_dataserver::manifest::read_instance_id;
use oxia_rt::Runtime;
use roble::FileFs;

const LOGO: [&str; 10] = [
    "      ⣼⣦⡀   ⣀⣀⣀⣀⣀⣀",
    "    ⢀⣾⣿⣿⣷ ⣴⣿⣿⣿⣿⣿⣿⠏",
    "    ⣼⣿⣿⣿⡏⠸⠿⠿⠿⠿⠿⠟⠉",
    "    ⢹⣿⣿⠏      ⠰⣿⣿⣿⣶⣄",
    "⢴⣶⣶⣶⣤⡙⠋  ⢀⣤⣤⡀  ⠘⣿⣿⣿⣿⣆",
    " ⢻⣿⣿⣿⣷⡀  ⠘⢿⡿⠇  ⢀⡈⠻⣿⣿⣿⣧",
    "  ⠹⢿⣿⣿⣿⡄      ⢠⣾⣿⣆ ⠈⠁",
    "    ⠉⠉⣉⣥⣤⣤⣤⣤⡄⢠⣿⣿⣿⣿",
    "    ⢠⣾⣿⣿⣿⣿⣿⡿⠃⢸⣿⣿⣿⠏",
    "    ⠘⠛⠛⠛⠛⠛⠉  ⠘⢿⣿⠃",
];

/// The width of the logo, in characters: the fields start past it.
const LOGO_WIDTH: usize = 22;

const GAP: &str = "    ";

/// A line of information printed on the right side of the logo.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Field {
    pub(crate) name: &'static str,
    pub(crate) value: String,
}

impl Field {
    pub(crate) fn new(name: &'static str, value: impl Into<String>) -> Self {
        Field {
            name,
            value: value.into(),
        }
    }
}

/// Where the metrics server serves the Prometheus metrics, or that it is
/// disabled.
pub(crate) fn get_metrics_field(options: &MetricOptions) -> Field {
    if !options.is_enabled() {
        return Field::new("Metrics Endpoint", "disabled");
    }
    let scheme = if options.tls.is_enabled() {
        "https"
    } else {
        "http"
    };
    let endpoint = format!("{scheme}://{}/metrics", options.bind_address);
    Field::new("Metrics Endpoint", endpoint)
}

/// That pprof is disabled: the Rust binary has no pprof server, and takes
/// `--profile` only for compatibility.
pub(crate) fn get_pprof_field() -> Field {
    Field::new("Pprof Endpoint", "disabled")
}

/// The instance id of the cluster that the data server in `data_dir` is bound
/// to.
pub(crate) fn get_instance_id_field(data_dir: &Path) -> Field {
    let read = Runtime::block_on_compio(|_| read_instance_id(&FileFs, data_dir));
    let instance_id = match read {
        Ok(Ok(Some(instance_id))) => instance_id,
        Ok(Ok(None)) => "unassigned".to_owned(),
        Ok(Err(_)) | Err(_) => "unknown".to_owned(),
    };
    Field::new("InstanceID", instance_id)
}

/// Writes the Oxia logo to `out`, with the fields and the version on its right
/// side. The caller leaves it out when the logs are in JSON, since the banner
/// would break their parsing.
///
/// As in Go, a banner that can't be written doesn't stop the service.
pub(crate) fn print(out: &mut impl Write, version: &str, mut fields: Vec<Field>) {
    let version = if version.is_empty() {
        "unknown"
    } else {
        version
    };
    fields.push(Field::new("Version", version));
    let name_width = fields.iter().map(|f| f.name.len()).max().unwrap_or(0);
    let info: Vec<String> = fields
        .iter()
        .map(|f| format!("{:<name_width$}  {}", f.name, f.value))
        .collect();
    let top = LOGO.len().saturating_sub(info.len()) / 2;

    let mut lines = vec![String::new()];
    for i in 0..LOGO.len().max(top + info.len()) {
        let mut line = LOGO.get(i).copied().unwrap_or_default().to_owned();
        if let Some(info) = i.checked_sub(top).and_then(|j| info.get(j)) {
            let padding = LOGO_WIDTH - line.chars().count();
            line = format!("{line}{}{GAP}{info}", " ".repeat(padding));
        }
        lines.push(line);
    }
    let _ = write!(out, "{}\n\n", lines.join("\n"));
    let _ = out.flush();
}

#[cfg(test)]
#[path = "../test/common/banner.rs"]
mod tests;
