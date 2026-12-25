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

use oxia_error::ProtocolError;
use oxia_error::{Code, Status};

use super::*;
use oxia_rpc::error::Problem;

/// The status of an error has the code and the reason of its protocol error,
/// or for the authority, Go's code with no reason.
#[test]
fn test_error_status() {
    for (error, protocol) in [
        (
            AssignmentError::NotInitialized,
            ProtocolError::NotInitialized,
        ),
        (
            AssignmentError::NamespaceNotFound,
            ProtocolError::NamespaceNotFound,
        ),
    ] {
        let status = Status::from(error.clone());
        assert_eq!(
            format!("{status:?}"),
            format!("{:?}", protocol.status(error.to_string(), None)),
            "{error}"
        );
        assert_eq!(ProtocolError::from_status(&status), Some(protocol));
    }

    let status = Status::from(AssignmentError::Authority(AuthorityError::NotIdentified));
    assert_eq!(
        format!("{status:?}"),
        format!(
            "{:?}",
            Status::new(Code::Internal, "oxia: authority not identified")
        )
    );
    let invalid = AuthorityError::Invalid {
        address: "h".to_owned(),
        problem: Problem::EmptyHost,
    };
    let status = Status::from(AssignmentError::Authority(invalid.clone()));
    assert_eq!(
        format!("{status:?}"),
        format!(
            "{:?}",
            Status::new(
                Code::InvalidArgument,
                format!("oxia: invalid authority address: {invalid}")
            )
        )
    );
    assert_eq!(ProtocolError::from_status(&status), None);
}
