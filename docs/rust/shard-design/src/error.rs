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

use crate::fanwal;
use crate::shard::Status;

#[derive(Clone, Debug, PartialEq)]
pub enum Error {
    NotLeader,
    NotMember,
    InvalidTerm {
        term: i64,
        current: i64,
    },
    InvalidStatus(Status),
    FollowerAhead {
        commit_offset: i64,
        durable_offset: i64,
    },
    BelowApplied {
        offset: i64,
        applied_offset: i64,
    },
    TooManyFollowers,
    Gap {
        offset: i64,
        next: i64,
    },
    NotApplied,
    Replicating,
    Canceled,
    Unavailable,
    Apply,
    Log(fanwal::Error),
}
impl From<fanwal::Error> for Error {
    fn from(error: fanwal::Error) -> Self {
        Error::Log(error)
    }
}
pub type Result<T, E = Error> = std::result::Result<T, E>;
