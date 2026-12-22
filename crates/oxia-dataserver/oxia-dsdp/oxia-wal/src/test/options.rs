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
fn test_options_default_is_go_segment_size_with_sync() {
    let options = Options::default();
    assert_eq!(options.segment_size, 64 * 1024 * 1024);
    assert!(options.sync_data);
    assert_eq!(options.memory_limit, 64 * 1024 * 1024);
}
