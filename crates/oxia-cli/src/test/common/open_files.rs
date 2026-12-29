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

/// From 1,024 files, which are enough for the other tests of the process.
#[test]
fn test_raise_limit() {
    let limit = getrlimit(Resource::Nofile);
    let usual = Rlimit {
        current: Some(1024),
        ..limit
    };
    setrlimit(Resource::Nofile, usual).unwrap();

    raise_limit();
    let raised = Rlimit {
        current: limit.maximum,
        ..limit
    };
    assert_eq!(getrlimit(Resource::Nofile), raised);
}
