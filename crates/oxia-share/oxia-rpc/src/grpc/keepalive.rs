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

use std::time::Duration;

/// The time without traffic before Go's sockets send the first TCP keep-alive
/// probe, which the connections of gRPC keep, both ways.
pub const TCP_KEEPALIVE_IDLE: Duration = Duration::from_secs(15);

/// The time between Go's TCP keep-alive probes.
pub const TCP_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);

/// The TCP keep-alive probes that go unanswered before Go's sockets fail the
/// connection.
pub const TCP_KEEPALIVE_RETRIES: u32 = 9;
