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

use buffa::MessageView;
use oxia_proto::replication::LogEntryView;

use super::*;

#[test]
fn test_follower_controller_error_statuses() {
    let errors = [
        (FollowerError::Closed, Code::FailedPrecondition),
        (FollowerError::Replicating, Code::FailedPrecondition),
        (FollowerError::Busy, Code::FailedPrecondition),
        (FollowerError::NotMember, Code::Aborted),
        (
            FollowerError::TruncateBelowCommitOffset {
                offset: 0,
                commit_offset: 1,
            },
            Code::FailedPrecondition,
        ),
        (
            FollowerError::InvalidTerm {
                term: 1,
                current: 2,
            },
            Code::FailedPrecondition,
        ),
        (
            FollowerError::UnsupportedFeatures {
                term: 1,
                features: Vec::new(),
            },
            Code::FailedPrecondition,
        ),
        (
            FollowerError::InvalidStatus { role: Role::Fenced },
            Code::FailedPrecondition,
        ),
        (
            unavailable(
                "x",
                FollowerError::Wal(WalError::Log(fanwal::Error::Closed)),
            ),
            Code::Unavailable,
        ),
        (
            FollowerError::InvalidNextOffset { offset: 5, last: 3 },
            Code::Unknown,
        ),
        (FollowerError::Canceled, Code::Unknown),
        (
            FollowerError::InvalidMessage(LogEntryView::decode_view(&[0xff]).unwrap_err()),
            Code::Internal,
        ),
        (
            FollowerError::Wal(WalError::Log(fanwal::Error::Closed)),
            Code::Unknown,
        ),
        (FollowerError::Db(DbError::Closed), Code::Unknown),
        (
            FollowerError::Apply(StateMachineError::UnknownEntryType),
            Code::Unknown,
        ),
    ];
    for (error, code) in errors {
        let message = error.to_string();
        let status = Status::from(error);
        assert_eq!(status.code(), code, "{message}");
        assert_eq!(status.message(), message);
    }
    assert_eq!(
        unavailable("x", FollowerError::Db(DbError::Closed)).to_string(),
        format!("x: oxia: resource unavailable; {}", DbError::Closed)
    );
}
