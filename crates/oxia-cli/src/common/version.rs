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

//! The version of the binary, as Go's `cmd/common/version`.

use std::fmt;
use std::sync::OnceLock;

use oxia_common::metric::{self, Gauge, KeyValue, Unit};
use serde::Serialize;

/// What `oxia-rs version` prints: the fields of `oxia version`, with the version of
/// Rust in place of Go's.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Info {
    version: &'static str,
    commit: &'static str,
    commit_time: &'static str,
    rust_version: &'static str,
    platform: String,
}

impl Info {
    /// This binary's, as its build script found it.
    pub(crate) fn current() -> Self {
        Self {
            version: env!("OXIA_VERSION"),
            commit: env!("OXIA_COMMIT"),
            commit_time: env!("OXIA_COMMIT_TIME"),
            rust_version: env!("OXIA_RUST_VERSION"),
            platform: format!("{}/{}", std::env::consts::OS, std::env::consts::ARCH),
        }
    }
}

/// Exports the build as the `oxia_build_info` gauge, once in the process, as Go's
/// `RegisterMetric`: its labels are the version, the commit and the version of
/// Rust, in place of Go's.
pub(crate) fn register_metric(info: &Info) {
    static BUILD_INFO: OnceLock<Gauge> = OnceLock::new();
    BUILD_INFO.get_or_init(|| {
        let labels = [
            KeyValue::new("version", info.version),
            KeyValue::new("commit", info.commit),
            KeyValue::new("rust_version", info.rust_version),
        ];
        // No unit: the exporter would add it to the name
        let description = "The build of the running oxia binary";
        metric::new_gauge("oxia_build_info", description, Unit(""), &labels, || 1)
    });
}

impl fmt::Display for Info {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "oxia-rs version {}\n  commit:      {}\n  commit time: {}\n  rust:        {}\n  platform:    {}\n",
            self.version, self.commit, self.commit_time, self.rust_version, self.platform
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn info() -> Info {
        Info {
            version: "0.18.0",
            commit: "5a189b41",
            commit_time: "2026-12-07T20:59:17Z",
            rust_version: "1.100.1",
            platform: "linux/x86_64".to_owned(),
        }
    }

    #[test]
    fn test_info_string() {
        assert_eq!(
            info().to_string(),
            "oxia-rs version 0.18.0\n  commit:      5a189b41\n  commit time: 2026-12-07T20:59:17Z\n  rust:        1.100.1\n  platform:    linux/x86_64\n"
        );
    }

    #[test]
    fn test_info_json() {
        assert_eq!(
            serde_json::to_value(info()).unwrap(),
            serde_json::json!({
                "version": "0.18.0",
                "commit": "5a189b41",
                "commitTime": "2026-12-07T20:59:17Z",
                "rustVersion": "1.100.1",
                "platform": "linux/x86_64",
            })
        );
    }

    #[test]
    fn test_register_metric_exports_build_info() {
        register_metric(&info());

        let text = metric::gather();
        let series = "oxia_build_info{commit=\"5a189b41\",otel_scope_name=\"oxia\",otel_scope_schema_url=\"\",otel_scope_version=\"\",rust_version=\"1.100.1\",version=\"0.18.0\"} 1\n";
        assert!(text.contains(series), "{text}");
        assert!(text.contains("# TYPE oxia_build_info gauge\n"));
    }

    #[test]
    fn test_get_reports_version_and_runtime() {
        let current = Info::current();
        for field in [
            current.version,
            current.commit,
            current.commit_time,
            current.rust_version,
        ] {
            assert!(!field.is_empty());
        }
        assert_eq!(
            current.platform,
            format!("{}/{}", std::env::consts::OS, std::env::consts::ARCH)
        );
    }
}
