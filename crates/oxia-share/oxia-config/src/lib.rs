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

//! The options that the servers share, from `oxiad/common/option`, with the
//! keys of their configuration files, and the comparison of the directories that they name.

mod defaults;
mod dirs;
mod duration;
mod error;
mod option;

pub use self::defaults::{DEFAULT_INTERNAL_PORT, DEFAULT_NAMESPACE, DEFAULT_PUBLIC_PORT};
pub use self::dirs::is_same_dir;
pub use self::option::{
    DEFAULT_LOG_LEVEL, DEFAULT_METRICS_PORT, LogOptions, MetricOptions, ObservabilityOptions,
};
pub use duration::Duration;
pub use error::{ParseDurationError, ResolveDirError};
