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

//! The errors of the data plane.

mod downstream;
mod session_manager;
mod shard;
mod sm;
mod stream;
mod wal;

pub use self::downstream::DownstreamError;
pub use self::session_manager::SessionError;
pub use self::shard::ShardError;
pub use self::sm::StateMachineError;
pub use self::stream::Cancelled;
pub use self::wal::WalError;
