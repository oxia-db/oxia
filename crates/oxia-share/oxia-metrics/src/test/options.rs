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

/// The case of Go's `TestMetricsFieldShowsTLSEndpoint`, and those without TLS and without metrics.
#[test]
fn test_metric_options_url() {
    let options = MetricOptions {
        bind_address: "0.0.0.0:8080".to_owned(),
        ..MetricOptions::default()
    };
    assert_eq!(
        options.url().as_deref(),
        Some("http://0.0.0.0:8080/metrics")
    );

    let over_tls = MetricOptions {
        tls: TlsOptions {
            cert_file: "cert.pem".to_owned(),
            key_file: "key.pem".to_owned(),
            ..TlsOptions::default()
        },
        ..options.clone()
    };
    assert_eq!(
        over_tls.url().as_deref(),
        Some("https://0.0.0.0:8080/metrics")
    );

    let disabled = MetricOptions {
        enabled: Some(false),
        ..options
    };
    assert_eq!(disabled.url(), None);
}

/// What is set stays, and the rest comes from the other options, then from the defaults.
#[test]
fn test_metric_options_merge() {
    let options = |enabled, bind_address: &str, cert_file: &str| MetricOptions {
        enabled,
        bind_address: bind_address.to_owned(),
        tls: TlsOptions {
            cert_file: cert_file.to_owned(),
            ..TlsOptions::default()
        },
    };

    let mut merged = options(Some(false), "", "");
    merged.merge(options(Some(true), "localhost:9090", "cert.pem"));
    assert_eq!(merged, options(Some(false), "localhost:9090", "cert.pem"));
    merged.fill_defaults();
    assert_eq!(merged, options(Some(false), "localhost:9090", "cert.pem"));

    let mut unset = MetricOptions::default();
    unset.fill_defaults();
    assert_eq!(unset, options(None, "0.0.0.0:8080", ""));
}
