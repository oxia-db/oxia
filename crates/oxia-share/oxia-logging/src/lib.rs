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

//! The logger of the servers, set up from their log options.

mod error;
mod logging;
mod options;

pub use self::error::UnknownLogLevel;
pub use self::logging::{DEFAULT_LOG_LEVEL, configure_logger, parse_log_level, reconfigure_logger};
pub use self::options::LogOptions;
