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

use oxia_error::{ProtocolError, Status};

use super::*;

#[test]
fn test_director_error_status() {
    let status = Status::from(DirectorError::Closed);
    assert_eq!(
        ProtocolError::from_status(&status),
        Some(ProtocolError::ResourceUnavailable)
    );
    let status = Status::from(DirectorError::InvalidTerm {
        term: 1,
        current: 2,
    });
    assert_eq!(
        ProtocolError::from_status(&status),
        Some(ProtocolError::InvalidTerm)
    );
    let status = Status::from(DirectorError::ShardNotMember { shard: 1 });
    assert_eq!(status.code(), oxia_error::Code::Unknown);
    let status = Status::from(DirectorError::Leader(LeaderError::Closed));
    assert_eq!(
        ProtocolError::from_status(&status),
        Some(ProtocolError::ResourceUnavailable)
    );
    let status = Status::from(DirectorError::Follower(FollowerError::Closed));
    assert_eq!(
        ProtocolError::from_status(&status),
        Some(ProtocolError::ResourceConflict)
    );
}
