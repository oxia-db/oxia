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

//! Reading the configuration files of the servers: YAML, as Go's yaml.v3
//! decoder reads it into the options (`common/codec`), and the durations that
//! they have (`oxiad/common/option`).

mod codec;
mod duration;
mod error;

pub use self::codec::{fill_unset, null_as_default, parse_yaml, read_file, read_yaml};
pub use self::duration::Duration;
pub use self::error::{CodecError, ParseDurationError};
