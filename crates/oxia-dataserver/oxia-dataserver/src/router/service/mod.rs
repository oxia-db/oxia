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

//! The router of each port of a data server, as the transport's service, as
//! Go's `publicRpcServer` and `internalRpcServer` are
//! ([routing](../../../../../../docs/rust/3-routing.md) §2, §6, §7): it finds
//! the shard of a call, in Go's order, and the core that runs it, and passes
//! the call to it as a stream, whose frames it relays until the shard ends
//! the call. [`serve_inbox`] is the other side of it, on the core of the
//! shard. The calls for no shard stay on the core ([`no_shard`](super::no_shard)).

mod control;
mod service;

pub use self::control::{ControlRouter, crosses_to_control};
pub use self::service::{CoreState, InternalRouter, PublicRouter, serve_inbox};

#[cfg(test)]
#[path = "../../test/router/service/mod.rs"]
pub(crate) mod tests;
