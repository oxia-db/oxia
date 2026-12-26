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

use buffa::MessageField;
use oxia_error::{Code, Status};
use oxia_proto::io::oxia::proto::v1::{GetResponse, PutResponse, Status as KvStatus, Version};

use super::*;

fn acked(version_id: i64) -> Result<PutResponse, Status> {
    Ok(PutResponse {
        status: KvStatus::OK.into(),
        version: MessageField::some(Version {
            version_id,
            ..Version::default()
        }),
        ..PutResponse::default()
    })
}

fn refused() -> Result<PutResponse, Status> {
    Ok(PutResponse {
        status: KvStatus::UNEXPECTED_VERSION_ID.into(),
        ..PutResponse::default()
    })
}

fn failed() -> Result<PutResponse, Status> {
    Err(Status::new(Code::Unavailable, "lost"))
}

fn read(value: &[u8], version_id: i64, modifications_count: i64) -> GetResponse {
    GetResponse {
        status: KvStatus::OK.into(),
        value: Some(value.to_vec()),
        version: MessageField::some(Version {
            version_id,
            modifications_count,
            ..Version::default()
        }),
        ..GetResponse::default()
    }
}

#[test]
fn test_history_check_keeps_the_last_acknowledged_put() {
    let mut history = History::new();
    history.record("a", b"1", &acked(0));
    history.record("a", b"2", &acked(3));
    assert_eq!(history.check("a", Some(&read(b"2", 3, 1))), Ok(()));
    assert_eq!(history.counts(), (2, 0));
    assert_eq!(history.keys().collect::<Vec<_>>(), ["a"]);
    assert_eq!(
        history.check("a", None),
        Err("\"a\": the acknowledged put 1 is lost".to_owned())
    );
    assert_eq!(
        history.check("a", Some(&read(b"1", 0, 0))),
        Err("\"a\": put 0 is the last one applied, before the acknowledged put 1".to_owned())
    );
    assert_eq!(
        history.check("a", Some(&read(b"2", 4, 1))),
        Err("\"a\": put 1 has version 4, but was acknowledged with 3".to_owned())
    );
    assert_eq!(
        history.check("a", Some(&read(b"9", 3, 1))),
        Err("\"a\": [57] is the value of no put".to_owned())
    );
}

#[test]
fn test_history_check_allows_a_put_whose_call_failed_either_way() {
    let mut history = History::new();
    history.record("a", b"1", &acked(0));
    history.record("a", b"2", &failed());
    assert_eq!(history.check("a", Some(&read(b"1", 0, 0))), Ok(()));
    assert_eq!(history.check("a", Some(&read(b"2", 1, 1))), Ok(()));
    assert_eq!(history.counts(), (1, 1));
    assert_eq!(
        history.check("a", Some(&read(b"2", 1, 2))),
        Err("\"a\": 3 puts applied, of 1 acknowledged and 1 unknown".to_owned())
    );
    let mut history = History::new();
    history.record("b", b"1", &failed());
    assert_eq!(history.check("b", None), Ok(()));
    assert_eq!(history.check("b", Some(&read(b"1", 5, 0))), Ok(()));
    assert_eq!(history.check("missing", None), Ok(()));
}

#[test]
fn test_history_check_finds_a_put_applied_twice_or_out_of_order() {
    let mut history = History::new();
    history.record("a", b"1", &failed());
    history.record("a", b"2", &acked(4));
    // Applied twice: the acknowledged put's version, and one more modification
    // than the puts that can have been applied
    assert_eq!(
        history.check("a", Some(&read(b"2", 4, 2))),
        Err("\"a\": 3 puts applied, of 1 acknowledged and 1 unknown".to_owned())
    );
    assert_eq!(
        history.check("a", Some(&read(b"1", 5, 1))),
        Err("\"a\": put 0 is the last one applied, before the acknowledged put 1".to_owned())
    );
    history.record("a", b"3", &failed());
    assert_eq!(
        history.check("a", Some(&read(b"3", 2, 2))),
        Err("\"a\": version 2 is before 4".to_owned())
    );
    assert_eq!(history.check("a", Some(&read(b"3", 6, 2))), Ok(()));
}

#[test]
fn test_history_check_finds_a_refused_put_applied() {
    let mut history = History::new();
    history.record("a", b"1", &refused());
    assert_eq!(history.counts(), (0, 0));
    assert_eq!(history.check("a", None), Ok(()));
    assert_eq!(
        history.check("a", Some(&read(b"1", 0, 0))),
        Err("\"a\": the refused put 0 is applied".to_owned())
    );
}

#[test]
fn test_history_check_finds_a_put_applied_that_a_server_refused_as_it_does_not_lead() {
    let mut history = History::new();
    let not_leader = ProtocolError::NodeIsNotLeader.status("a follower", None);
    history.record("a", b"1", &Err(not_leader));
    history.record("a", b"2", &failed());
    history.record("b", b"3", &refused());
    assert_eq!(history.counts(), (0, 1));
    let refused: Vec<_> = history.refused().collect();
    assert_eq!(refused, [("a", b"1".as_slice()), ("b", b"3".as_slice())]);
    assert_eq!(
        history.check("a", Some(&read(b"1", 0, 0))),
        Err("\"a\": the refused put 0 is applied".to_owned())
    );
    assert_eq!(history.check("a", Some(&read(b"2", 0, 0))), Ok(()));
}

#[test]
#[should_panic(expected = "a put of \"a\" already had the value [49]")]
fn test_history_record_refuses_a_value_twice() {
    let mut history = History::new();
    history.record("a", b"1", &acked(0));
    history.record("a", b"1", &acked(1));
}
