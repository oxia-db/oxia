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

//! The errors of the data server's API.

mod assignment;
mod authority;
mod decode;
mod headers;
mod messages;
mod stream;

pub use self::assignment::AssignmentError;
pub use self::authority::{AuthorityError, Problem};
pub use self::decode::decode_error;
pub use self::headers::MetadataError;
pub use self::messages::LeadError;
pub use self::stream::Cancelled;
