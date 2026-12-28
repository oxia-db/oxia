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

//! The messages of `common/proto`, and of the files of googleapis and gRPC that
//! Oxia uses, generated at build time by buffa (D41), in one module per
//! protobuf package.
//!
//! Each message has an owned type, and a view, in the package's
//! `__buffa::view`, that borrows its bytes from the buffer that it was decoded
//! from. The string fields are bytes, since Go doesn't check that they are
//! UTF-8 and a key can be any bytes, except in the coordinator's files:
//! `metadata.proto`, whose documents are stored with protobuf's JSON mapping,
//! and `admin.proto`, its service, and in those of googleapis and gRPC, whose
//! strings Go checks. A field that a message doesn't know is kept, and written
//! back, as Go does.

#[allow(missing_docs)]
mod generated {
    include!(concat!(env!("OUT_DIR"), "/protos.rs"));
}

pub use generated::*;

mod client_ext;
mod metadata_ext;
mod namespace;
pub mod services;

pub use self::client_ext::InvalidKey;
pub use self::metadata_ext::ConfigurationInvalid;
pub use self::namespace::DEFAULT_NAMESPACE;

// The allocator of the tests, whose counters `allocated_bytes` reads (D39)
#[cfg(test)]
oxia_rt::test_global_allocator!();
