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

use std::path::Path;

use super::*;

#[test]
fn test_factory_options_ensure_defaults_fills_missing_fields() {
    let mut config = FactoryConfig {
        data_dir: PathBuf::new(),
        cache_size_mb: 0,
        ..FactoryConfig::default()
    };
    config.ensure_defaults();
    assert_eq!(config.data_dir, Path::new("data"));
    assert_eq!(config.cache_size_mb, 100);
}

#[test]
fn test_factory_options_ensure_defaults_keeps_set_fields() {
    let mut config = FactoryConfig {
        data_dir: PathBuf::from("/my/data"),
        cache_size_mb: 7,
        notifications_retention: Duration::from_secs(1),
        close_grace: Duration::from_secs(2),
        meter_provider: None,
    };
    let set = format!("{config:?}");
    config.ensure_defaults();
    assert_eq!(format!("{config:?}"), set);
    assert_eq!(
        set,
        "FactoryConfig { data_dir: \"/my/data\", cache_size_mb: 7, \
         notifications_retention: 1s, close_grace: 2s, metered: false }"
    );
}
