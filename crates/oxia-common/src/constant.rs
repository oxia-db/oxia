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

//! Constants of `common/constant`, and its errors.

use std::time::Duration;

mod errors;

pub use errors::{Error, LeaderHint, with_unknown_reason};

/// The prefix of the keys that Oxia keeps for itself.
pub const INTERNAL_KEY_PREFIX: &[u8] = b"__oxia/";

/// The namespace of a request that names none.
pub const DEFAULT_NAMESPACE: &str = "default";

/// The longest timeout of a session.
pub const MAX_SESSION_TIMEOUT: Duration = Duration::from_secs(5 * 60);

/// The shortest timeout of a session.
pub const MIN_SESSION_TIMEOUT: Duration = Duration::from_secs(2);

/// The longest message that a client or a server takes.
pub const MAX_GRPC_FRAME_SIZE: usize = 256 * 1024 * 1024;
