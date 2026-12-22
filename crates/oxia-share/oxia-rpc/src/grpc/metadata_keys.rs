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

//! The metadata keys of the calls and the size of their frames.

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
