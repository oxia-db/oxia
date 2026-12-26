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

//! The banner, from Go's `banner.go`.

use std::fmt;

use oxia_config::MetricOptions;

#[cfg(test)]
#[path = "test/banner.rs"]
mod tests;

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

/// The Oxia logo, with lines of information on its right side, which it displays: what the server
/// is, its fields in the order that they are added, and its version.
///
/// A server doesn't print it when its logs are in JSON, since it would break their parsing.
#[derive(Clone, Debug)]
pub struct Banner {
    fields: Vec<(&'static str, String)>,
    version: String,
}

impl Banner {
    /// The banner of a server that is a `component`, such as `DATASERVER`, of `version`, if it is
    /// known.
    #[must_use]
    pub fn new(component: &str, version: &str) -> Self {
        let version = if version.is_empty() {
            "unknown"
        } else {
            version
        };
        Banner {
            fields: vec![("Component", component.to_owned())],
            version: version.to_owned(),
        }
    }

    /// Adds the field `name`, with its `value`.
    #[must_use]
    pub fn field(mut self, name: &'static str, value: impl fmt::Display) -> Self {
        self.fields.push((name, value.to_string()));
        self
    }

    /// Adds where the server serves its Prometheus metrics, or that it doesn't.
    #[must_use]
    pub fn metrics(self, options: &MetricOptions) -> Self {
        const NAME: &str = "Metrics Endpoint";
        if !options.is_enabled() {
            return self.field(NAME, "disabled");
        }
        let scheme = if options.tls.is_enabled() {
            "https"
        } else {
            "http"
        };
        self.field(
            NAME,
            format_args!("{scheme}://{}/metrics", options.bind_address),
        )
    }

    /// Adds that pprof is disabled: the Rust servers have no pprof server.
    #[must_use]
    pub fn pprof(self) -> Self {
        self.field("Pprof Endpoint", "disabled")
    }
}

impl fmt::Display for Banner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let version = ("Version", self.version.as_str());
        let fields = self
            .fields
            .iter()
            .map(|(name, value)| (*name, value.as_str()));
        let fields: Vec<_> = fields.chain([version]).collect();
        let name_width = fields.iter().map(|(name, _)| name.len()).max();
        let name_width = name_width.unwrap_or(0);
        // In the middle of the logo, which has no line past its last
        let top = LOGO.len().saturating_sub(fields.len()) / 2;
        for i in 0..LOGO.len().max(top + fields.len()) {
            let logo = LOGO.get(i).copied().unwrap_or_default();
            match i.checked_sub(top).and_then(|i| fields.get(i)) {
                Some((name, value)) => {
                    write!(f, "\n{logo:<LOGO_WIDTH$}{GAP}{name:<name_width$}  {value}")?
                }
                None => write!(f, "\n{logo}")?,
            }
        }
        f.write_str("\n\n")
    }
}
