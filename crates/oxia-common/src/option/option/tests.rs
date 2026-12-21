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

use super::*;

#[test]
fn test_observability_options_fill_defaults() {
    let mut options = ObservabilityOptions::default();

    options.fill_defaults();

    assert_eq!(options.metric.bind_address, "0.0.0.0:8080");
    assert_eq!(options.metric.enabled, None);
    assert_eq!(options.log.level, "info");
}

#[test]
fn test_observability_options_fill_defaults_keeps_what_is_set() {
    let yaml = "
metric:
  enabled: false
  bindAddress: localhost:9090
  tls:
    certFile: cert.pem
log:
  level: debug
";
    let mut options: ObservabilityOptions = serde_saphyr::from_str(yaml).unwrap();

    options.fill_defaults();

    let expected = ObservabilityOptions {
        metric: MetricOptions {
            enabled: Some(false),
            bind_address: "localhost:9090".to_owned(),
            tls: TlsOptions {
                cert_file: "cert.pem".to_owned(),
                ..TlsOptions::default()
            },
        },
        log: LogOptions {
            level: "debug".to_owned(),
        },
    };
    assert_eq!(options, expected);
}

/// The metrics are served unless `enabled` is false.
#[test]
fn test_metric_options_is_enabled() {
    for (enabled, expected) in [(None, true), (Some(true), true), (Some(false), false)] {
        let options = MetricOptions {
            enabled,
            ..MetricOptions::default()
        };

        assert_eq!(options.is_enabled(), expected, "{enabled:?}");
    }
}
