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

pub use errors::{LeaderHint, ProtocolError, with_unknown_reason};

/// The prefix of the keys that Oxia keeps for itself.
pub const INTERNAL_KEY_PREFIX: &[u8] = b"__oxia/";

/// The namespace of a request that names none.
pub const DEFAULT_NAMESPACE: &str = "default";

/// The port of the clients' calls by default.
pub const DEFAULT_PUBLIC_PORT: u16 = 6648;

/// The port of the calls between the nodes by default.
pub const DEFAULT_INTERNAL_PORT: u16 = 6649;

/// The longest timeout of a session.
pub const MAX_SESSION_TIMEOUT: Duration = Duration::from_secs(5 * 60);

/// The shortest timeout of a session.
pub const MIN_SESSION_TIMEOUT: Duration = Duration::from_secs(2);

/// The longest message that a client or a server takes.
pub const MAX_GRPC_FRAME_SIZE: usize = 256 * 1024 * 1024;

/// The header of the term of a replication stream.
pub const METADATA_TERM: &str = "term";

/// The header of the namespace of a stream.
pub const METADATA_NAMESPACE: &str = "namespace";

/// The header of the shard of a stream.
pub const METADATA_SHARD_ID: &str = "shard-id";

/// The header of the lowest hash that a split child keeps.
pub const METADATA_SPLIT_HASH_RANGE_MIN: &str = "split-hash-range-min";

/// The header of the highest hash that a split child keeps.
pub const METADATA_SPLIT_HASH_RANGE_MAX: &str = "split-hash-range-max";

/// The header of the lowest hash of the parent of a split child.
pub const METADATA_SPLIT_PARENT_HASH_RANGE_MIN: &str = "split-parent-hash-range-min";

/// The header of the highest hash of the parent of a split child.
pub const METADATA_SPLIT_PARENT_HASH_RANGE_MAX: &str = "split-parent-hash-range-max";

/// The header of the instance of the cluster that a call of the internal port
/// is for.
pub const METADATA_INSTANCE_ID: &str = "instance-id";
