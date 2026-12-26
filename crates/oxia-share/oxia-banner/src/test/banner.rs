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

use oxia_tls::TlsOptions;

use super::*;

/// The lines of the fields of `banner`, whose names have the width of the longest.
fn fields(banner: &Banner) -> Vec<String> {
    let text = banner.to_string();
    let fields = text.lines().filter_map(|line| {
        let field: String = line.chars().skip(LOGO_WIDTH).collect();
        field.strip_prefix(GAP).map(str::to_owned)
    });
    fields.collect()
}

fn metrics_field(options: &MetricOptions) -> String {
    fields(&Banner::new("SERVER", "1.2.3").metrics(options)).swap_remove(1)
}

#[test]
fn test_metrics_field_shows_endpoint() {
    let options = MetricOptions {
        bind_address: "0.0.0.0:8080".to_owned(),
        ..MetricOptions::default()
    };
    assert_eq!(
        metrics_field(&options),
        "Metrics Endpoint  http://0.0.0.0:8080/metrics"
    );
}

#[test]
fn test_metrics_field_shows_tls_endpoint() {
    let options = MetricOptions {
        bind_address: "0.0.0.0:8080".to_owned(),
        tls: TlsOptions {
            cert_file: "cert.pem".to_owned(),
            key_file: "key.pem".to_owned(),
            ..TlsOptions::default()
        },
        ..MetricOptions::default()
    };
    assert_eq!(
        metrics_field(&options),
        "Metrics Endpoint  https://0.0.0.0:8080/metrics"
    );
}

#[test]
fn test_metrics_field_shows_disabled() {
    let options = MetricOptions {
        enabled: Some(false),
        bind_address: "0.0.0.0:8080".to_owned(),
        ..MetricOptions::default()
    };
    assert_eq!(metrics_field(&options), "Metrics Endpoint  disabled");
}

#[test]
fn test_pprof_field_shows_disabled() {
    let banner = Banner::new("SERVER", "1.2.3").pprof();
    assert_eq!(fields(&banner)[1], "Pprof Endpoint  disabled");
}

#[test]
fn test_banner_shows_fields_next_to_logo() {
    let banner = Banner::new("DATASERVER", "1.2.3").field("Data Dir", "./data/db");

    let out = banner.to_string();
    assert!(out.starts_with('\n') && out.ends_with("\n\n"), "{out:?}");
    let lines: Vec<&str> = out.trim_matches('\n').split('\n').collect();
    assert_eq!(lines[2], LOGO[2]);
    assert_eq!(lines[3], format!("{}      Component  DATASERVER", LOGO[3]));
    assert_eq!(lines[4], format!("{}     Data Dir   ./data/db", LOGO[4]));
    assert_eq!(lines[5], format!("{}    Version    1.2.3", LOGO[5]));
    assert_eq!(lines.len(), LOGO.len());
}

/// More fields than the logo has lines: those past it are padded to the
/// width of the logo.
#[test]
fn test_banner_shows_fields_past_the_logo() {
    let mut banner = Banner::new("SERVER", "1.2.3");
    for _ in 1..LOGO.len() {
        banner = banner.field("Name", "value");
    }

    let out = banner.to_string();
    let lines: Vec<&str> = out.trim_matches('\n').split('\n').collect();
    assert_eq!(lines.len(), LOGO.len() + 1);
    let last = format!("{}{GAP}Version    1.2.3", " ".repeat(LOGO_WIDTH));
    assert_eq!(lines[LOGO.len()], last);
}

#[test]
fn test_banner_unknown_version() {
    let out = Banner::new("SERVER", "").to_string();
    assert!(out.contains("Version    unknown"), "{out}");
}
