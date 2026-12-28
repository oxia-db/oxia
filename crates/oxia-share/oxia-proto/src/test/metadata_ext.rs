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

use oxia_ds_key::compare::Encoder;

use crate::io::oxia::proto::v1::KeySorting;
use crate::replication::KeySortingType;

#[test]
fn test_key_sorting_type_to_key_sorting() {
    assert_eq!(
        KeySortingType::NATURAL.to_key_sorting(),
        KeySorting::KEY_SORTING_NATURAL
    );
    assert_eq!(
        KeySortingType::HIERARCHICAL.to_key_sorting(),
        KeySorting::KEY_SORTING_HIERARCHICAL
    );
    // The data servers keep the keys in hierarchical order when the key sorting is not set
    assert_eq!(
        KeySortingType::UNKNOWN.to_key_sorting(),
        KeySorting::KEY_SORTING_HIERARCHICAL
    );
}

#[test]
fn test_key_sorting_type_to_encoder() {
    let encoder = |key_sorting: KeySortingType| Option::<Encoder>::from(key_sorting);
    assert_eq!(encoder(KeySortingType::NATURAL), Some(Encoder::Natural));
    assert_eq!(
        encoder(KeySortingType::HIERARCHICAL),
        Some(Encoder::Hierarchical)
    );
    // A database keeps its own
    assert_eq!(encoder(KeySortingType::UNKNOWN), None);
}
