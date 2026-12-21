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

//! The codes and the statuses that calls end with, as grpc-go gives them, and
//! the limits of gRPC's messages and metadata that Oxia keeps. grpc-compio
//! puts them on the wire, as grpc-go does for the Go server; the texts of the
//! statuses are Oxia's own, since clients act on the codes (D46).

mod headers;
mod message;
mod metadata_keys;

pub(crate) use self::headers::MAX_HEADER_LIST_SIZE;
pub use self::message::{MAX_SEND_MESSAGE_LEN, PREFIX_LEN};
pub use self::metadata_keys::{
    MAX_GRPC_FRAME_SIZE, METADATA_INSTANCE_ID, METADATA_NAMESPACE, METADATA_SHARD_ID,
    METADATA_SPLIT_HASH_RANGE_MAX, METADATA_SPLIT_HASH_RANGE_MIN,
    METADATA_SPLIT_PARENT_HASH_RANGE_MAX, METADATA_SPLIT_PARENT_HASH_RANGE_MIN, METADATA_TERM,
};
