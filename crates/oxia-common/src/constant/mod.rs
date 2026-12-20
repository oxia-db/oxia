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

mod constant;
mod errors;

pub use self::constant::{
    DEFAULT_INTERNAL_PORT, DEFAULT_NAMESPACE, DEFAULT_PUBLIC_PORT, INTERNAL_KEY_PREFIX,
    MAX_GRPC_FRAME_SIZE, MAX_SESSION_TIMEOUT, METADATA_INSTANCE_ID, METADATA_NAMESPACE,
    METADATA_SHARD_ID, METADATA_SPLIT_HASH_RANGE_MAX, METADATA_SPLIT_HASH_RANGE_MIN,
    METADATA_SPLIT_PARENT_HASH_RANGE_MAX, METADATA_SPLIT_PARENT_HASH_RANGE_MIN, METADATA_TERM,
    MIN_SESSION_TIMEOUT,
};
pub use errors::{LeaderHint, ProtocolError, with_unknown_reason};
