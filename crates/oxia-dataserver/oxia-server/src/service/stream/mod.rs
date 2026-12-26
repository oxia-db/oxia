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

//! How the handler of a call runs, and what it streams.
//!
//! A handler runs on the task of its call, and is dropped as the client goes
//! away ([`stream_replies`]).

pub(crate) use self::batches::Batches;
pub(crate) use self::handler::TaskReplies;

mod batches;
mod handler;

pub(crate) use self::handler::{ReplyStream, stream_replies};
