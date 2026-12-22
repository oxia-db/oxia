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

/// The most metadata that a call's header block may carry, both ways:
/// grpc-go's `defaultServerMaxHeaderListSize` and
/// `defaultClientMaxHeaderListSize`, which Oxia keeps, with no soft limit
/// below it. grpc-compio's defaults are gRPC C++'s 16 KiB, and 8 KiB from
/// which it refuses calls at random, which a large bearer token could reach.
pub(crate) const MAX_HEADER_LIST_SIZE: u32 = 16 << 20;
