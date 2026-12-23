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

/// The longest message that a client or a server takes.
pub const MAX_GRPC_FRAME_SIZE: usize = 256 * 1024 * 1024;

/// The length of the prefix of a message: a byte that says how it is
/// compressed, then its length, in four bytes, big-endian.
pub const PREFIX_LEN: usize = 5;

/// The largest message that a server sends: grpc-go's default, `MaxInt32`,
/// which Oxia keeps, less the prefix, so that a message with its prefix fits
/// in the most that h2 takes at once, `MaxInt32` bytes. No message of Oxia's
/// comes near either.
pub const MAX_SEND_MESSAGE_LEN: usize = i32::MAX as usize - PREFIX_LEN;
