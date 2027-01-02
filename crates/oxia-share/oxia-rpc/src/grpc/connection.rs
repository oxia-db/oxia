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

/// The window that HTTP/2 starts with, of a stream or of a connection, as grpc-go's.
pub const WINDOW_SIZE: u32 = 65_535;

/// How long a client has for the TLS handshake of a new connection, and then to
/// start HTTP/2 on it, before the server closes it: grpc-go's
/// `connectionTimeout`, which covers both.
pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(120);

/// How long the calls that are left on a port that stops may take to end. What
/// they are for, such as the shards of a data server, has closed by then, and has
/// ended its calls: what still runs only waits for its client, who may never take
/// what is left. The port then cuts the call, where Go's `GracefulStop` waits for
/// ever. A client that is only slow has the time to take what was sent to it, with
/// the status of its call.
pub const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// How many calls a client may cancel before the server takes them up: any number, as with grpc-go. Past
/// `h2`'s default, 20, the server would close the connection under the client's other calls, e.g. when the
/// deadlines of many calls pass while the slot is busy. That guards a limit on the calls open at once, and
/// the servers have none.
pub const MAX_PENDING_ACCEPT_RESET_STREAMS: usize = usize::MAX;
