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
use bytes::Bytes;
use http::HeaderMap;
use oxia_rt::Instant;

use crate::method::Method;

/// The head of a call: what the shard serves it by.
#[derive(Debug, PartialEq)]
pub struct Open {
    /// The method that the call names.
    pub method: &'static Method,
    /// The shard of the call.
    pub shard: i64,
    /// The term of a replication stream, from its headers: -1 from a leader
    /// that predates them.
    pub term: Option<i64>,
    /// The headers of the call, as the client sent them.
    pub metadata: HeaderMap,
    /// When the call's deadline passes, if its client set one: the call is
    /// cancelled then.
    pub deadline: Option<Instant>,
}

/// A frame that the shard reads.
#[derive(Debug, PartialEq)]
pub enum ToShard {
    /// A request message.
    Message(Bytes),
    /// The client has sent all its request messages.
    HalfClose,
    /// The client is gone: it reset the call, or its deadline passed, or the
    /// connection broke. What the call still held is dropped.
    Cancel,
}

/// The call was cancelled: the client is gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cancelled;
