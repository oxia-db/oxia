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

use std::time::UNIX_EPOCH;

use super::*;

const SECOND: Duration = Duration::from_secs(1);

fn candidate() -> LeaseRecord {
    LeaseRecord::new("me", 15, UNIX_EPOCH + 100 * SECOND)
}

/// The record of a holder, which says that it was renewed at `renewed`.
fn held(holder: &str, seconds: i32, renewed: u64) -> LeaseRecord {
    LeaseRecord {
        acquire_time: Some("1970-01-01T00:00:01.000000Z".to_owned()),
        lease_transitions: 7,
        ..LeaseRecord::new(holder, seconds, UNIX_EPOCH + Duration::from_secs(renewed))
    }
}

#[test]
fn test_first_record() {
    let time = Some("1970-01-01T00:01:40.000000Z".to_owned());
    let expected = LeaseRecord {
        holder_identity: "me".to_owned(),
        lease_duration_seconds: 15,
        acquire_time: time.clone(),
        renew_time: time,
        lease_transitions: 0,
    };
    assert_eq!(candidate(), expected);
}

#[test]
fn test_holder_renews_at_any_time() {
    let seen_at = Instant::now();
    for now in [seen_at, seen_at + 14 * SECOND, seen_at + 100 * SECOND] {
        let record = held("me", 15, 50).succeeded_by(candidate(), seen_at, now);
        let record = record.unwrap();
        assert_eq!(record.acquire_time.unwrap(), "1970-01-01T00:00:01.000000Z");
        assert_eq!(record.renew_time.unwrap(), "1970-01-01T00:01:40.000000Z");
        assert_eq!(record.lease_transitions, 7);
    }
}

#[test]
fn test_another_waits_until_the_record_expires() {
    let seen_at = Instant::now();
    // For as long as the record says, whatever the candidate would write, and whatever the clock of the
    // holder: it may be far ahead, or far behind
    for (seconds, renewed) in [(15, 0), (15, 1_000_000), (40, 0)] {
        let last = held("other", seconds, renewed);
        let expires_at = seen_at + Duration::from_secs(seconds as u64);
        let before = expires_at - Duration::from_millis(1);
        assert_eq!(last.succeeded_by(candidate(), seen_at, seen_at), None);
        assert_eq!(last.succeeded_by(candidate(), seen_at, before), None);

        let taken = last.succeeded_by(candidate(), seen_at, expires_at);
        let expected = LeaseRecord {
            lease_transitions: 8,
            ..candidate()
        };
        assert_eq!(taken, Some(expected));
    }
}

#[test]
fn test_released_lease_is_free_at_once() {
    let released = held("other", 15, 50).released(UNIX_EPOCH + 60 * SECOND);
    let time = Some("1970-01-01T00:01:00.000000Z".to_owned());
    let expected = LeaseRecord {
        holder_identity: String::new(),
        lease_duration_seconds: 1,
        acquire_time: time.clone(),
        renew_time: time,
        lease_transitions: 7,
    };
    assert_eq!(released, expected);

    let now = Instant::now();
    let taken = released.succeeded_by(candidate(), now, now).unwrap();
    assert_eq!(taken.holder_identity, "me");
    assert_eq!(taken.lease_transitions, 8);
}

/// An operator may write any number.
#[test]
fn test_numbers_out_of_range() {
    let now = Instant::now();
    let mut last = held("other", -1, 0);
    last.lease_transitions = i32::MAX;
    let taken = last.succeeded_by(candidate(), now, now).unwrap();
    assert_eq!(taken.lease_transitions, i32::MAX);

    last.lease_duration_seconds = i32::MAX;
    assert_eq!(last.succeeded_by(candidate(), now, now), None);
}

/// A Lease as a Go coordinator wrote it, and as the API server gave it.
#[test]
fn test_lease_keeps_what_it_does_not_know() {
    let stored = json!({
        "apiVersion": "coordination.k8s.io/v1",
        "kind": "Lease",
        "metadata": {
            "creationTimestamp": "2026-12-18T08:09:23Z",
            "labels": { "app": "oxia" },
            "name": "chaos-beta-status",
            "namespace": "oxia-chaos",
            "resourceVersion": "3303945",
            "uid": "5f5325d5-765b-4375-9037-117d70d77a9d",
        },
        "spec": {
            "acquireTime": "2026-12-27T23:59:42.933954Z",
            "holderIdentity": "chaos-beta-3",
            "leaseDurationSeconds": 15,
            "leaseTransitions": 1798,
            "renewTime": "2026-12-28T00:12:03.593610Z",
        },
    });
    let mut lease: Lease = serde_json::from_value(stored.clone()).unwrap();
    assert_eq!(lease.record.holder_identity, "chaos-beta-3");
    assert_eq!(lease.record.lease_transitions, 1798);
    assert_eq!(json!(lease), stored);

    lease.record = lease.record.released(UNIX_EPOCH);
    let mut expected = stored;
    expected["spec"] = json!({
        "acquireTime": "1970-01-01T00:00:00.000000Z",
        "holderIdentity": "",
        "leaseDurationSeconds": 1,
        "leaseTransitions": 1798,
        "renewTime": "1970-01-01T00:00:00.000000Z",
    });
    assert_eq!(json!(lease), expected);
}

#[test]
fn test_new_lease() {
    let expected = json!({
        "apiVersion": "coordination.k8s.io/v1",
        "kind": "Lease",
        "metadata": { "name": "status" },
        "spec": {
            "acquireTime": "1970-01-01T00:01:40.000000Z",
            "holderIdentity": "me",
            "leaseDurationSeconds": 15,
            "leaseTransitions": 0,
            "renewTime": "1970-01-01T00:01:40.000000Z",
        },
    });
    assert_eq!(json!(Lease::new("status", candidate())), expected);
}

/// `kubectl create` may leave a Lease without a holder, or without a spec.
#[test]
fn test_lease_without_a_holder_is_free() {
    for stored in [json!({"metadata": {}}), json!({"metadata": {}, "spec": {}})] {
        let lease: Lease = serde_json::from_value(stored).unwrap();
        let now = Instant::now();
        let taken = lease.record.succeeded_by(candidate(), now, now).unwrap();
        assert_eq!(taken.lease_transitions, 1);
    }
}
