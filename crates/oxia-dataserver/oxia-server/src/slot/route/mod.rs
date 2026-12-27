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

//! Which slot runs a call: that is all that "route" means here. Which services a port has is in the
//! start of the data slots.

mod method;
mod placement;
mod route;

pub(super) use self::method::{find_method, opens_shard};
pub(super) use self::placement::ShardPlacement;
pub(super) use self::route::{route_call, route_internal_call};
