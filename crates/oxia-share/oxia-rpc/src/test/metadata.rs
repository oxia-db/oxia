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
fn test_with_outgoing_metadata_merges_values() {
    let mut metadata = HeaderMap::new();
    metadata.append("existing", HeaderValue::from_static("a"));
    metadata.append("replaced", HeaderValue::from_static("old"));
    let supplier: MetadataValueSupplier = Rc::new(|| {
        HashMap::from([
            ("replaced".to_owned(), "new".to_owned()),
            ("Added".to_owned(), "b".to_owned()),
        ])
    });

    with_outgoing_metadata(&mut metadata, &supplier).unwrap();

    let values = |name| metadata.get_all(name).iter().collect::<Vec<_>>();
    assert_eq!(values("existing"), ["a"]);
    assert_eq!(values("replaced"), ["new"]);
    assert_eq!(values("added"), ["b"]);
}

#[test]
fn test_with_outgoing_metadata_keeps_context_without_values() {
    let mut metadata = HeaderMap::new();
    let supplier: MetadataValueSupplier = Rc::new(HashMap::new);

    with_outgoing_metadata(&mut metadata, &supplier).unwrap();

    assert!(metadata.is_empty());
}

#[test]
fn test_with_outgoing_metadata_refuses_malformed_metadata() {
    let mut metadata = HeaderMap::new();
    for (key, value) in [("bad key", "a"), ("key", "bad\nvalue")] {
        let supplier: MetadataValueSupplier =
            Rc::new(move || HashMap::from([(key.to_owned(), value.to_owned())]));

        let status = with_outgoing_metadata(&mut metadata, &supplier).unwrap_err();

        assert_eq!(status.code(), Code::Internal, "{key}");
    }
}
