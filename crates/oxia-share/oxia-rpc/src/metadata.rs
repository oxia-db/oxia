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

//! The metadata that a pool of clients adds to each of its calls, as Go's
//! `common/rpc/metadata.go`.

use std::collections::HashMap;
use std::rc::Rc;

use http::{HeaderMap, HeaderName, HeaderValue};

use oxia_error::{Code, Status};

#[cfg(test)]
#[path = "test/metadata.rs"]
mod tests;

/// Gives the metadata that a pool adds to each of its calls, as Go's
/// `MetadataValueSupplier`: it is asked again for each call, so that a value
/// that changes, such as the id of the instance of a server once a cluster
/// binds it, goes out as it is then.
pub type MetadataValueSupplier = Rc<dyn Fn() -> HashMap<String, String>>;

/// Sets the values of `values_supplier` in `metadata`, each in place of the
/// values of its name there, as Go's `withOutgoingMetadata`.
///
/// # Errors
///
/// `Internal`, when a name or a value can't be a header of HTTP/2, which
/// grpc-go fails the call with when it sends it.
pub fn with_outgoing_metadata(
    metadata: &mut HeaderMap,
    values_supplier: &MetadataValueSupplier,
) -> Result<(), Status> {
    for (key, value) in values_supplier() {
        let name = HeaderName::try_from(key.to_ascii_lowercase());
        let value = HeaderValue::try_from(value);
        let (Ok(name), Ok(value)) = (name, value) else {
            let message = format!("malformed metadata {key:?}");
            return Err(Status::new(Code::Internal, message));
        };
        metadata.insert(name, value);
    }
    Ok(())
}
