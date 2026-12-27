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
use oxia_db::Rejection;
use oxia_proto::replication::LogEntryView;

use super::*;

#[test]
fn a_shard_error_has_the_status_that_go_gives_it() {
    let closed = || ShardError::LogFailed(fanwal::Error::Closed);
    let undecoded = LogEntryView::decode_view(&[0xff]).unwrap_err();
    let protocol = [
        (ShardError::Closed, ProtocolError::ResourceUnavailable),
        (ShardError::NotMember, ProtocolError::NodeIsNotMember),
        (
            ShardError::NotLeader { role: Role::Fenced },
            ProtocolError::NodeIsNotLeader,
        ),
        (
            ShardError::TermInvalid {
                term: 1,
                current: 2,
            },
            ProtocolError::InvalidTerm,
        ),
        (
            ShardError::RoleInvalid { role: Role::Fenced },
            ProtocolError::InvalidStatus,
        ),
        (
            ShardError::TermFeaturesUnsupported {
                term: 1,
                features: vec![EnumValue::from(999)],
            },
            ProtocolError::UnsupportedFeatures,
        ),
        (
            ShardError::TruncateBelowCommitOffset {
                offset: 0,
                commit_offset: 1,
            },
            ProtocolError::ResourceConflict,
        ),
        (
            ShardError::StreamAlreadyOpen,
            ProtocolError::ResourceConflict,
        ),
        (ShardError::LogRewound, ProtocolError::ResourceUnavailable),
        (
            ShardError::EntryNotApplied { offset: 1 },
            ProtocolError::ResourceUnavailable,
        ),
        (
            closed().change_failed("x"),
            ProtocolError::ResourceUnavailable,
        ),
        (
            ShardError::SessionTimeoutInvalid { timeout_ms: 1 },
            ProtocolError::InvalidSessionTimeout,
        ),
        (ShardError::SessionNotFound, ProtocolError::SessionNotFound),
    ];
    for (error, expected) in protocol {
        let message = error.to_string();
        let status = Status::from(error);
        assert_eq!(
            ProtocolError::from_status(&status),
            Some(expected),
            "{message}"
        );
        assert_eq!(status.message(), message);
    }
    let others = [
        (ShardError::AllFollowersAttached, Code::Unknown),
        (ShardError::Cancelled, Code::Cancelled),
        (ClientGone.into(), Code::Cancelled),
        (ShardError::StreamEnded, Code::Unknown),
        (
            ShardError::EntryOffsetInvalid { offset: 5, last: 3 },
            Code::Unknown,
        ),
        (ShardError::MessageInvalid(undecoded), Code::Internal),
        (closed(), Code::Unknown),
        (
            ShardError::DatabaseFailed(DbError::UnsupportedComparison(9)),
            Code::Unknown,
        ),
        (
            ShardError::WriteRejected(Rejection::InvalidSequentialKey("x")),
            Code::Unknown,
        ),
    ];
    for (error, code) in others {
        let message = error.to_string();
        let status = Status::from(error);
        assert_eq!(status.code(), code, "{message}");
        assert_eq!(status.message(), message);
    }
}

#[test]
fn an_unavailable_shard_says_what_failed_and_why() {
    let error = ShardError::DatabaseFailed(DbError::UnsupportedComparison(9)).change_failed("x");
    let expected = format!(
        "x: oxia: resource unavailable; {}",
        DbError::UnsupportedComparison(9)
    );
    assert_eq!(error.to_string(), expected);
}

/// The status of a follower goes on as it is, but for the metadata of its
/// trailers, which grpc-go doesn't pass on.
#[test]
fn the_status_of_a_follower_goes_on_without_its_metadata() {
    let expected = Status::from(ProtocolError::InvalidTerm);
    let mut status = expected.clone();
    let value = "v".parse().unwrap();
    status.metadata_mut().insert("x-test", value);
    let status = Status::from(ShardError::FollowerCallFailed(status));
    assert_eq!(format!("{status:?}"), format!("{expected:?}"));
}

/// The database of a shard closes with it, or for a change of it: its clients try again.
#[test]
fn a_closed_database_is_a_closed_shard() {
    let error = ShardError::from(DbError::Closed);
    assert!(matches!(error, ShardError::Closed), "{error}");
    let error = ShardError::from(DbError::UnsupportedControlRequest);
    assert!(matches!(error, ShardError::DatabaseFailed(_)), "{error}");
}

#[test]
fn a_term_without_notifications_has_the_status_that_go_gives_it() {
    let status = ShardError::NotificationsNotEnabled.status();
    let protocol = ProtocolError::from_status(&status);
    assert_eq!(protocol, Some(ProtocolError::NotificationsNotEnabled));
}
