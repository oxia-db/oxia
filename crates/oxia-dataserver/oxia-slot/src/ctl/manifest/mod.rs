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

//! The `MANIFEST` of a data server, as `oxiad/dataserver/manifest` is in Go:
//! the id of the cluster's instance that the server is bound to, in the
//! database's directory. `Handshake` binds the server, and the internal port
//! refuses the calls that carry another id.
//!
//! The file is the JSON that Go writes, byte for byte (`json`), and it is replaced as
//! Go's `common/commonio` replaces it: through a temporary file, synced, then
//! renamed into place, and the directory synced.

mod json;
mod manifest;

pub use self::manifest::{Binding, Manifest, read_instance_id};
