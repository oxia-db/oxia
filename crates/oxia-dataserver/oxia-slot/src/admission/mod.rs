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

//! What lets a call in before its handler, by one question on each server:
//! - `authority`, on the public port: was it sent to an authority that the assignments allow
//!   ([`AuthorityControl`])?
//! - `instance`, on the internal port and on the server of the ctl slot that its calls cross to: does
//!   it come from the cluster that the server is bound to ([`InstanceControl`])?
//!
//! Both are layers of grpc-compio's, so they run on the slot that serves the call. The token of the
//! call is checked before that, at the port, by grpc-compio's `Authenticate` (`oxia-auth`).

mod authority;
mod instance;

pub(crate) use self::authority::{AuthorityControl, CalledAuthority};
pub(crate) use self::instance::{InstanceControl, ServerInstance};
