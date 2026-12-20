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

use std::fs;
use std::path::PathBuf;

use oxia_common::security::TlsOptions;
use oxia_dataserver::manifest::Manifest;

use super::*;

#[test]
fn test_metrics_field_shows_endpoint() {
    let options = MetricOptions {
        bind_address: "0.0.0.0:8080".to_owned(),
        ..MetricOptions::default()
    };
    assert_eq!(
        metrics_field(&options),
        Field::new("Metrics Endpoint", "http://0.0.0.0:8080/metrics")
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
        Field::new("Metrics Endpoint", "https://0.0.0.0:8080/metrics")
    );
}

#[test]
fn test_metrics_field_shows_disabled() {
    let options = MetricOptions {
        enabled: Some(false),
        bind_address: "0.0.0.0:8080".to_owned(),
        ..MetricOptions::default()
    };
    assert_eq!(
        metrics_field(&options),
        Field::new("Metrics Endpoint", "disabled")
    );
}

#[test]
fn test_pprof_field_shows_disabled() {
    assert_eq!(pprof_field(), Field::new("Pprof Endpoint", "disabled"));
}

#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_instance_id_field_shows_instance_id() {
    let dir = TempDir::new("instance-id");
    oxia_runtime::dst::run(|_| async {
        let mut manifest = Manifest::open(FileFs, &dir.0).await.unwrap();
        manifest.set_instance_id("instance-1").await.unwrap();
    });

    assert_eq!(
        instance_id_field(&dir.0),
        Field::new("InstanceID", "instance-1")
    );
}

#[test]
#[cfg_attr(compio_sim, ignore = "sim: OS threads or a child process")]
fn test_instance_id_field_shows_unassigned() {
    let dir = TempDir::new("unassigned");
    assert_eq!(
        instance_id_field(&dir.0),
        Field::new("InstanceID", "unassigned")
    );
}

#[test]
fn test_instance_id_field_shows_unknown() {
    let dir = TempDir::new("unknown");
    fs::write(dir.0.join("MANIFEST"), "{not-json").unwrap();

    assert_eq!(
        instance_id_field(&dir.0),
        Field::new("InstanceID", "unknown")
    );
}

#[test]
fn test_print_shows_fields_next_to_logo() {
    let mut out = Vec::new();
    print(
        &mut out,
        "1.2.3",
        vec![
            Field::new("Component", "DATASERVER"),
            Field::new("Data Dir", "./data/db"),
        ],
    );

    let out = String::from_utf8(out).unwrap();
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
fn test_print_shows_fields_past_the_logo() {
    let mut out = Vec::new();
    let fields = (0..LOGO.len()).map(|_| Field::new("Name", "value"));
    print(&mut out, "1.2.3", fields.collect());

    let out = String::from_utf8(out).unwrap();
    let lines: Vec<&str> = out.trim_matches('\n').split('\n').collect();
    assert_eq!(lines.len(), LOGO.len() + 1);
    let last = format!("{}{GAP}Version  1.2.3", " ".repeat(LOGO_WIDTH));
    assert_eq!(lines[LOGO.len()], last);
}

#[test]
fn test_print_unknown_version() {
    let mut out = Vec::new();
    print(&mut out, "", Vec::new());
    let out = String::from_utf8(out).unwrap();
    assert!(out.contains("Version  unknown"), "{out}");
}

/// A directory of the test's, removed after it.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> TempDir {
        let dir =
            std::env::temp_dir().join(format!("oxia-rs-banner-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        TempDir(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
