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

use std::collections::BTreeMap;
use std::path::Path;

use serde::Deserialize;
use serde_json::Value;

use super::*;

/// The documents that Go's codec_test.go writes, with the JSON of what they hold.
const GO: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../oxiad/common/metadata/codec/testdata"
);

/// The same documents as written here, which Go's `TestDocumentsFromRust` reads. To write them again,
/// run the tests with `UPDATE_GOLDEN=1`.
const RUST: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/testdata/document");

/// Go's TestDocumentsGolden: the documents with a value in every field, and the empty ones.
#[test]
fn test_documents_golden() {
    check_documents::<ClusterConfiguration>(&["configuration", "configuration_empty"]);
    check_documents::<ClusterStatus>(&["status", "status_empty"]);
}

fn check_documents<D: Document>(names: &[&str]) {
    for name in names {
        let json: Value = serde_json::from_str(&read(GO, &format!("{name}.json"))).unwrap();
        let document: D = serde_json::from_value(json.clone()).unwrap();
        // Every field that Go has is in the message
        assert_eq!(serde_json::to_value(&document).unwrap(), json, "{name}");

        let written_by_go = read(GO, &format!("{name}.yaml"));
        assert_eq!(D::from_yaml(&written_by_go).unwrap(), document, "{name}");

        let yaml = document.to_yaml().unwrap();
        check_golden(&format!("{name}.yaml"), &yaml);
        assert_eq!(D::from_yaml(&yaml).unwrap(), document, "{name}");
    }
}

/// Go's TestStringsGolden: the strings that need care, as a key and as a value.
#[test]
fn test_strings_golden() {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Text {
        text: String,
        yaml: String,
        /// Go writes some that it reads as something else.
        #[serde(default)]
        read_back: bool,
    }
    let texts: Vec<Text> = serde_json::from_str(&read(GO, "strings.json")).unwrap();

    let mut written = Vec::new();
    for Text {
        text,
        yaml,
        read_back,
    } in texts
    {
        let document = ClusterConfiguration {
            allow_extra_authorities: vec![text.clone()],
            annotations: BTreeMap::from([(text.clone(), text.clone())]),
            ..Default::default()
        };
        if read_back {
            let read = ClusterConfiguration::from_yaml(&yaml);
            assert_eq!(read.unwrap(), document, "{text:?} in {yaml}");
        }
        let yaml = document.to_yaml().unwrap();
        let read = ClusterConfiguration::from_yaml(&yaml);
        assert_eq!(read.unwrap(), document, "{text:?} in {yaml}");
        written.push(serde_json::json!({"text": text, "yaml": yaml}));
    }
    check_golden(
        "strings.json",
        &serde_json::to_string_pretty(&written).unwrap(),
    );
}

/// The documents that Go accepts and that read as something else here, or as nothing: what no one writes,
/// and what the parser of serde-saphyr refuses.
const DIFFERENT: [&str; 20] = [
    // An enum as a float. No one but a coordinator writes a status, with integers
    "namespaces: {default: {shards: {1: {status: 08}}}}",
    "namespaces: {default: {shards: {1: {status: 1.0}}}}",
    "namespaces: {default: {shards: {1: {status: 5.}}}}",
    "namespaces: {default: {shards: {1: {status: 1e3}}}}",
    "namespaces: {default: {shards: {1: {status: 1E3}}}}",
    "namespaces: {default: {shards: {1: {status: 1e+3}}}}",
    "namespaces: {default: {shards: {1: {status: 1e6}}}}",
    "namespaces: {default: {shards: {1: {status: 100000.0}}}}",
    "namespaces: {default: {shards: {1: {status: 1e-4567}}}}",
    // A sign inside a number
    "annotations: {0b-1: a}",
    "shardIdGenerator: 0b-1",
    "namespaces: {default: {shards: {0b-1: {term: 1}}}}",
    "namespaces: {default: {shards: {1: {status: 0b-1}}}}",
    // A dash alone in a flow mapping
    "annotations: {a: -}",
    "namespaces: {default: {shards: {1: {status: -}}}}",
    // Another spelling of a key that isn't a finite number
    "annotations: {.Inf: a}",
    "annotations: {.NaN: a}",
    "annotations: {+.INF: a}",
    "annotations: {123456789012345678901234567890123456789012345: a}",
    // Bytes, which are refused here
    "annotations: {a: !!binary aGk=}",
];

/// Go's TestDecodeGolden: every document that Go accepts reads as the same one, but for [`DIFFERENT`].
#[test]
fn test_decode_golden() {
    #[derive(Deserialize)]
    struct Decoded {
        document: String,
        yaml: String,
        json: Value,
    }
    let all: Vec<Decoded> = serde_json::from_str(&read(GO, "decoded.json")).unwrap();
    let mut different = Vec::new();
    for Decoded {
        document,
        yaml,
        json,
    } in all
    {
        let read = if document == "status" {
            ClusterStatus::from_yaml(&yaml).map(|status| serde_json::to_value(status).unwrap())
        } else {
            ClusterConfiguration::from_yaml(&yaml)
                .map(|config| serde_json::to_value(config).unwrap())
        };
        if !json.is_null()
            && !DIFFERENT.contains(&yaml.as_str())
            && read.as_ref().ok() != Some(&json)
        {
            different.push(format!("{yaml:?}: {read:?}, and in Go {json}"));
        }
    }
    assert!(different.is_empty(), "{}", different.join("\n"));
}

fn read(directory: &str, name: &str) -> String {
    let path = Path::new(directory).join(name);
    std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

fn check_golden(name: &str, contents: &str) {
    if std::env::var_os("UPDATE_GOLDEN").is_some() {
        std::fs::create_dir_all(RUST).unwrap();
        std::fs::write(Path::new(RUST).join(name), contents).unwrap();
    }
    assert_eq!(read(RUST, name), contents, "write it with UPDATE_GOLDEN=1");
}
