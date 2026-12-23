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

use oxia_error::Status as GrpcStatus;

use crate::controller::lead::leader_controller::error::LeaderError;
use crate::controller::lead::session_manager::SessionError;
use crate::controller::term::Role;
use buffa::EnumValue;
use oxia_error::Code;
use oxia_error::ProtocolError;

#[test]
fn test_leader_error_status() {
    let status = GrpcStatus::from(LeaderError::InvalidTerm {
        term: 1,
        current: 2,
    });
    assert_eq!(
        ProtocolError::from_status(&status),
        Some(ProtocolError::InvalidTerm)
    );
    let status = GrpcStatus::from(LeaderError::UnsupportedFeatures {
        term: 1,
        features: vec![EnumValue::from(999)],
    });
    assert_eq!(
        ProtocolError::from_status(&status),
        Some(ProtocolError::UnsupportedFeatures)
    );
    let status = GrpcStatus::from(LeaderError::NotLeader);
    assert_eq!(
        ProtocolError::from_status(&status),
        Some(ProtocolError::NodeIsNotLeader)
    );
    let status = GrpcStatus::from(LeaderError::InvalidStatus { role: Role::Fenced });
    assert_eq!(
        ProtocolError::from_status(&status),
        Some(ProtocolError::InvalidStatus)
    );
    let status = GrpcStatus::from(LeaderError::Closed);
    assert_eq!(
        ProtocolError::from_status(&status),
        Some(ProtocolError::ResourceUnavailable)
    );
    let status = GrpcStatus::from(LeaderError::Session(SessionError::SessionNotFound));
    assert_eq!(
        ProtocolError::from_status(&status),
        Some(ProtocolError::SessionNotFound)
    );
    let status = GrpcStatus::from(LeaderError::AllFollowersAttached);
    assert_eq!(status.code(), Code::Unknown);
    let status = GrpcStatus::from(LeaderError::Cancelled);
    assert_eq!(status.code(), Code::Cancelled);
}

/// The status of a follower goes on as it is, but for the metadata of its
/// trailers, which grpc-go doesn't pass on.
#[test]
fn test_leader_error_status_of_a_follower() {
    let expected = GrpcStatus::from(ProtocolError::InvalidTerm);
    let mut status = expected.clone();
    let value = "v".parse().unwrap();
    status.metadata_mut().insert("x-test", value);
    let status = GrpcStatus::from(LeaderError::Rpc(status));
    assert_eq!(format!("{status:?}"), format!("{expected:?}"));
}
