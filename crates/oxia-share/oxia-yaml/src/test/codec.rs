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

use std::io::ErrorKind;
use std::path::PathBuf;

use super::*;

#[test]
fn test_read_yaml() {
    let dir = TempDir::new("read");
    let path = dir.write(
        r#"
name: "test-service"
port: 9000
enabled: true
required: "value"
"#,
    );

    let config: GoConfig = read_yaml(&path).unwrap();

    let expected = GoConfig {
        name: "test-service".to_owned(),
        port: 9000,
        enabled: true,
        required: "value".to_owned(),
    };
    assert_eq!(config, expected);
}

#[test]
fn test_read_yaml_file_not_found() {
    let dir = TempDir::new("not-found");
    let path = dir.0.join("config.yaml");

    let error = read_yaml::<GoConfig>(&path).unwrap_err();

    let CodecError::Read { source, .. } = &error else {
        panic!("{error:?}");
    };
    assert_eq!(source.kind(), ErrorKind::NotFound);
    assert!(
        error.to_string().contains(&*path.to_string_lossy()),
        "{error}"
    );
}

#[test]
fn test_read_yaml_invalid_yaml() {
    let dir = TempDir::new("invalid");
    let path = dir.write(
        r#"
name: "test"
port: [invalid yaml syntax
"#,
    );

    let error = read_yaml::<GoConfig>(&path).unwrap_err();

    assert!(matches!(error, CodecError::Parse { .. }), "{error:?}");
    assert!(error.to_string().contains("YAML"), "{error}");
}

/// A file is read once, and what it had then is parsed as more than one type, as `read_yaml` reads each.
#[test]
fn test_parse_yaml_of_a_file_that_was_read_once() {
    let dir = TempDir::new("parse");
    let path = dir.write("name: test-service\nport: 010\n");
    let yaml = read_file(&path).unwrap();
    let read: GoConfig = read_yaml(&path).unwrap();
    fs::remove_file(&path).unwrap();

    assert_eq!(parse_yaml::<GoConfig>(&path, &yaml).unwrap(), read);
    let config: Config = parse_yaml(&path, &yaml).unwrap();
    assert_eq!(config.name, "test-service");
    let empty: GoConfig = parse_yaml(&path, b"").unwrap();
    assert_eq!(empty, GoConfig::default());

    let error = parse_yaml::<GoConfig>(&path, b"port: [").unwrap_err();
    assert!(matches!(error, CodecError::Parse { .. }), "{error:?}");
    assert!(
        error.to_string().contains(&*path.to_string_lossy()),
        "{error}"
    );
    let error = read_file(&path).unwrap_err();
    let CodecError::Read { source, .. } = &error else {
        panic!("{error:?}");
    };
    assert_eq!(source.kind(), ErrorKind::NotFound);
}

/// What yaml.v3 takes, and how, as Go's `TryReadAndInitConf` read each file
/// into options with a field of each of these kinds.
#[test]
fn test_read_yaml_reads_as_yaml_v3() {
    let name = |name: &str| Config {
        name: name.to_owned(),
        ..Config::default()
    };
    let port = |port: i64| Config {
        port,
        ..Config::default()
    };
    let enabled = |enabled: bool| Config {
        enabled: Some(enabled),
        ..Config::default()
    };
    let address = |address: &str| Config {
        section: Section {
            address: address.to_owned(),
        },
        ..Config::default()
    };
    let cases = [
        // No value
        ("", Config::default()),
        ("# a comment\n", Config::default()),
        ("~\n", Config::default()),
        ("section:\n", Config::default()),
        ("name:\n", Config::default()),
        ("port: ~\n", Config::default()),
        ("enabled: ~\n", Config::default()),
        // The first document only
        ("name: a\n---\nname: b\n", name("a")),
        ("---\nname: a\n", name("a")),
        ("name: a\n...\n", name("a")),
        ("\u{feff}name: a\n", name("a")),
        // The keys that the options don't have
        (
            "unknown: 1\nsection:\n  address: a:1\n  extra: [1, 2]\n",
            address("a:1"),
        ),
        ("Name: a\n", Config::default()),
        // A scalar where a string goes
        ("name: 6648\n", name("6648")),
        ("name: 1.5\n", name("1.5")),
        ("name: true\n", name("true")),
        ("name: !!str 123\n", name("123")),
        // Neither a variable nor an include
        ("name: ${HOME}/x\n", name("${HOME}/x")),
        ("name: $HOME\n", name("$HOME")),
        ("name: !include other.yaml\n", name("other.yaml")),
        // YAML 1.1's booleans
        ("enabled: no\n", enabled(false)),
        ("enabled: off\n", enabled(false)),
        ("enabled: n\n", enabled(false)),
        ("enabled: On\n", enabled(true)),
        ("enabled: TRUE\n", enabled(true)),
        // The integers
        ("port: 0x100\n", port(256)),
        ("port: 1_000\n", port(1000)),
        ("port: 010\n", port(8)),
        ("port: 0o17\n", port(15)),
        ("port: +5\n", port(5)),
        ("port: -5\n", port(-5)),
        // Merge keys, aliases and flow mappings
        (
            "base: &b\n  address: m:1\nsection:\n  <<: *b\n",
            address("m:1"),
        ),
        ("x: &d /tmp/a\nname: *d\n", name("/tmp/a")),
        (
            "{name: a, enabled: false}\n",
            Config {
                enabled: Some(false),
                ..name("a")
            },
        ),
    ];
    let dir = TempDir::new("as-yaml-v3");
    for (yaml, expected) in cases {
        let config: Config = read_yaml(&dir.write(yaml)).unwrap();
        assert_eq!(config, expected, "{yaml:?}");
    }
}

/// What yaml.v3 refuses too, but a float where an integer goes, which
/// yaml.v3 truncates, and YAML 1.1's booleans in quotes, which yaml.v3 reads
/// as booleans.
#[test]
fn test_read_yaml_refuses_as_yaml_v3() {
    let dir = TempDir::new("refuses");
    for yaml in [
        "name: a\nname: b\n",
        "section:\n  address: a\nsection:\n  address: b\n",
        "section: 5\n",
        "section: []\n",
        "section:\n\taddress: a\n",
        "enabled: 1\n",
        "enabled: \"true\"\n",
        "port: \"\"\n",
        "port: \"6648\"\n",
        "port: 9223372036854775808\n",
        // Not refused by yaml.v3
        "port: 1.5\n",
        "enabled: \"yes\"\n",
        "enabled: 'off'\n",
    ] {
        let error = read_yaml::<Config>(&dir.write(yaml)).unwrap_err();
        assert!(
            matches!(error, CodecError::Parse { .. }),
            "{yaml:?}: {error:?}"
        );
    }
}

/// Unlike yaml.v3, which reads a null first document as no value, the null
/// documents are skipped for the next one.
#[test]
fn test_read_yaml_skips_null_documents() {
    let dir = TempDir::new("null-documents");
    for yaml in ["---\n~\n---\nname: b\n", "---\n---\nname: b\n"] {
        let config = read_yaml::<Config>(&dir.write(yaml)).unwrap();
        assert_eq!(config.name, "b", "{yaml:?}");
    }
}

/// The options of Go's tests of `TryReadAndInitConf`, whose fields have no
/// `null_as_default`.
#[derive(Debug, Default, PartialEq, Deserialize)]
#[serde(default)]
struct GoConfig {
    name: String,
    port: i64,
    enabled: bool,
    required: String,
}

/// Options with a field of each kind that the options of the servers have.
#[derive(Debug, Default, PartialEq, Deserialize)]
#[serde(default)]
struct Config {
    #[serde(deserialize_with = "null_as_default")]
    name: String,
    #[serde(deserialize_with = "null_as_default")]
    port: i64,
    enabled: Option<bool>,
    #[serde(deserialize_with = "null_as_default")]
    section: Section,
}

#[derive(Debug, Default, PartialEq, Deserialize)]
#[serde(default)]
struct Section {
    #[serde(deserialize_with = "null_as_default")]
    address: String,
}

/// A directory of the test, removed once dropped.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("oxia-codec-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        TempDir(dir)
    }

    /// Writes `yaml` in the configuration file of the directory.
    fn write(&self, yaml: &str) -> PathBuf {
        let path = self.0.join("config.yaml");
        fs::write(&path, yaml).unwrap();
        path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn test_fill_unset() {
    fn fill<T: Default + PartialEq>(mut value: T, other: T) -> T {
        fill_unset(&mut value, other);
        value
    }
    assert_eq!(fill("", "other"), "other");
    assert_eq!(fill("set", "other"), "set");
    assert_eq!(fill("set", ""), "set");
    assert_eq!(fill(0, 2), 2);
    assert_eq!(fill(1, 2), 1);
    // A false can't be told from a value that isn't set, but in an option
    assert!(fill(false, true));
    assert!(fill(true, false));
    assert_eq!(fill(None, Some(true)), Some(true));
    assert_eq!(fill(Some(false), Some(true)), Some(false));
}
