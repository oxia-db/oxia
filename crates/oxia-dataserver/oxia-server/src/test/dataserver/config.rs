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

use oxia_server_config::Config;

use super::fixtures::new_server;

/// What a server starts from shows its configuration, and that it has a coordinator.
#[test]
fn test_server_config_debug() {
    let debug = format!("{:?}", new_server(Config::default()));
    assert!(
        debug.starts_with("DataServer { config: Config { "),
        "{debug}"
    );
    assert!(debug.ends_with(", initial_shards: None, .. }"), "{debug}");
}
