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

use oxia_rt::{JoinHandle, spawn};
use serde_json::{Value, json};

use super::*;
use crate::kubernetes::tests::{FakeApi, Fault, NAMESPACE, eventually};

const GET: &str = "GET /apis/coordination.k8s.io/v1/namespaces/ns/leases/status";
const POST: &str = "POST /apis/coordination.k8s.io/v1/namespaces/ns/leases";
const PUT: &str = "PUT /apis/coordination.k8s.io/v1/namespaces/ns/leases/status";

/// Times that a test can wait for.
const TIMES: ElectionTimes = ElectionTimes {
    lease_seconds: 1,
    renew_deadline: Duration::from_millis(300),
    retry_period: Duration::from_millis(20),
};

fn election(api: &FakeApi, name: &str) -> Rc<Election> {
    let client = Rc::new(Client::try_new(api.server.clone(), NAMESPACE).unwrap());
    Rc::new(Election::new(client, "status", name, TIMES))
}

fn held_by(holder: &str) -> Value {
    json!({
        "acquireTime": "2026-12-28T00:00:00.000000Z",
        "holderIdentity": holder,
        "leaseDurationSeconds": 1,
        "leaseTransitions": 3,
        "renewTime": "2026-12-28T00:00:00.000000Z",
    })
}

fn holder(api: &FakeApi) -> Value {
    api.lease("status")["spec"]["holderIdentity"].clone()
}

/// Has `election` take the Lease and renew it, until it is lost or `ctx` ends.
async fn lead(election: &Rc<Election>, ctx: &CancellationToken) -> JoinHandle<()> {
    election.acquire_lease(ctx).await.unwrap();
    let (election, ctx) = (Rc::clone(election), ctx.clone());
    spawn(async move { election.renew_lease(&ctx).await })
}

#[compio::test]
async fn test_election_creates_the_lease_and_gives_it_up() {
    let api = FakeApi::start().await;
    let (me, ctx) = (election(&api, "me"), CancellationToken::new());
    assert_eq!(me.holder(), None);
    let leading = lead(&me, &ctx).await;
    assert_eq!(me.holder().unwrap(), "me");
    let created = api.lease("status")["spec"].clone();
    assert_eq!(created["holderIdentity"], "me");
    assert_eq!(created["leaseDurationSeconds"], 1);
    assert_eq!(created["leaseTransitions"], 0);
    assert_eq!(created["acquireTime"], created["renewTime"]);

    // A renewal is one request
    eventually(|| api.requests(PUT) >= 3).await;
    assert_eq!((api.requests(GET), api.requests(POST)), (1, 1));
    let renewed = api.lease("status")["spec"].clone();
    assert_eq!(renewed["acquireTime"], created["acquireTime"]);
    assert_ne!(renewed["renewTime"], created["renewTime"]);
    assert_eq!(renewed["leaseTransitions"], 0);

    ctx.cancel();
    leading.await.unwrap();
    let released = api.lease("status")["spec"].clone();
    assert_eq!(released["holderIdentity"], "");
    assert_eq!(released["leaseDurationSeconds"], 1);
    assert_eq!(me.holder(), None);

    // Another takes it at once
    let (other, ctx) = (election(&api, "other"), CancellationToken::new());
    let started = Instant::now();
    other.acquire_lease(&ctx).await.unwrap();
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(api.lease("status")["spec"]["leaseTransitions"], 1);
    drop((me, other));
    api.close().await;
}

#[compio::test]
async fn test_election_waits_until_the_holder_stops() {
    let api = FakeApi::start().await;
    // Its times are long gone, which says nothing about the holder
    api.put_lease("status", held_by("other"));
    let (me, ctx) = (election(&api, "me"), CancellationToken::new());
    let started = Instant::now();
    let waiting = {
        let (me, ctx) = (Rc::clone(&me), ctx.clone());
        spawn(async move { me.acquire_lease(&ctx).await })
    };
    eventually(|| me.holder().as_deref() == Some("other")).await;

    // Each change of the record starts the wait over, and a change of the rest of the Lease doesn't
    sleep(Duration::from_millis(500)).await;
    let renewed_at = Instant::now();
    let mut renewed = held_by("other");
    renewed["renewTime"] = json!("1970-01-01T00:00:00.000000Z");
    api.put_lease("status", renewed.clone());
    sleep(Duration::from_millis(500)).await;
    api.put_lease("status", renewed);
    waiting.await.unwrap().unwrap();
    assert!(renewed_at.elapsed() >= Duration::from_secs(1));
    assert!(started.elapsed() >= Duration::from_millis(1500));

    let taken = api.lease("status");
    assert_eq!(taken["spec"]["holderIdentity"], "me");
    assert_eq!(taken["spec"]["leaseTransitions"], 4);
    assert_eq!(taken["metadata"]["labels"], json!({"app": "oxia"}));
    drop(me);
    api.close().await;
}

/// A coordinator that was started again with the same name goes on as the holder.
#[compio::test]
async fn test_election_takes_its_own_lease_at_once() {
    let api = FakeApi::start().await;
    api.put_lease("status", held_by("me"));
    let (me, ctx) = (election(&api, "me"), CancellationToken::new());
    me.acquire_lease(&ctx).await.unwrap();
    let spec = api.lease("status")["spec"].clone();
    assert_eq!(spec["acquireTime"], "2026-12-28T00:00:00.000000Z");
    assert_eq!(spec["leaseTransitions"], 3);
    drop(me);
    api.close().await;
}

/// The part of Go's TestProviderWaitToBecomeLeaderSignalsLeaseLoss that takes its time.
#[compio::test]
async fn test_election_is_lost_without_a_renewal_in_time() {
    for fault in [Fault::Answer(500, ""), Fault::Hang] {
        let api = FakeApi::start().await;
        let (me, ctx) = (election(&api, "me"), CancellationToken::new());
        let leading = lead(&me, &ctx).await;
        let failing_at = Instant::now();
        api.fail(move |_| Some(fault.clone()));
        leading.await.unwrap();
        // Before the Lease expires for another
        let took = failing_at.elapsed();
        assert!(
            took >= TIMES.renew_deadline && took < Duration::from_secs(1),
            "{took:?}"
        );
        // It may still be the holder, for all it knows, and takes the Lease again
        api.heal();
        me.acquire_lease(&ctx).await.unwrap();
        assert_eq!(api.lease("status")["spec"]["leaseTransitions"], 0);
        drop(me);
        api.close().await;
    }
}

#[compio::test]
async fn test_election_survives_failures_before_the_deadline() {
    let api = FakeApi::start().await;
    let (me, ctx) = (election(&api, "me"), CancellationToken::new());
    let leading = lead(&me, &ctx).await;
    for _ in 0..3 {
        api.fail(|_| Some(Fault::Answer(500, "")));
        let failed = api.requests(PUT);
        eventually(|| api.requests(PUT) > failed + 1).await;
        api.heal();
        let renewed = api.lease("status")["spec"]["renewTime"].clone();
        eventually(|| api.lease("status")["spec"]["renewTime"] != renewed).await;
    }
    ctx.cancel();
    leading.await.unwrap();
    assert_eq!(holder(&api), "");
    drop(me);
    api.close().await;
}

#[compio::test]
async fn test_election_is_lost_to_another_at_once() {
    // A Lease that another gave up since is lost too: it led meanwhile
    for (lease, expected) in [("other", Some("other")), ("", None)] {
        let api = FakeApi::start().await;
        let (me, ctx) = (election(&api, "me"), CancellationToken::new());
        let leading = lead(&me, &ctx).await;
        api.put_lease("status", held_by(lease));
        leading.await.unwrap();
        assert_eq!(me.holder().as_deref(), expected);
        assert_eq!(holder(&api), lease);
        drop(me);
        api.close().await;
    }
}

#[compio::test]
async fn test_holder_keeps_a_lease_that_others_changed() {
    let api = FakeApi::start().await;
    let (me, ctx) = (election(&api, "me"), CancellationToken::new());
    let leading = lead(&me, &ctx).await;
    // `kubectl annotate`: the next renewal is for another version
    api.put_lease("status", api.lease("status")["spec"].clone());
    let renewed = api.lease("status")["spec"]["renewTime"].clone();
    eventually(|| api.lease("status")["spec"]["renewTime"] != renewed).await;
    assert_eq!(
        api.lease("status")["metadata"]["labels"],
        json!({"app": "oxia"})
    );

    // `kubectl delete`
    api.delete_lease("status");
    eventually(|| holder(&api) == "me").await;
    assert_eq!(api.requests(POST), 2);
    ctx.cancel();
    leading.await.unwrap();
    drop(me);
    api.close().await;
}

#[compio::test]
async fn test_election_tries_again_until_the_context_ends() {
    let api = FakeApi::start().await;
    api.fail(|_| Some(Fault::Answer(500, "")));
    let (me, ctx) = (election(&api, "me"), CancellationToken::new());
    let waiting = {
        let (me, ctx) = (Rc::clone(&me), ctx.clone());
        spawn(async move { me.acquire_lease(&ctx).await })
    };
    eventually(|| api.requests(GET) >= 3).await;
    ctx.cancel();
    assert!(matches!(waiting.await.unwrap(), Err(MetadataError::Closed)));
    drop(me);
    api.close().await;
}

/// Two that want a Lease that is free: one creates it, or takes it, and the other waits.
#[compio::test]
async fn test_election_has_one_winner() {
    let api = FakeApi::start().await;
    let (one, two) = (election(&api, "one"), election(&api, "two"));
    for _ in 0..2 {
        one.look().await.unwrap();
        two.look().await.unwrap();
        assert!(one.claim().await.unwrap());
        two.claim().await.unwrap_err();
        assert!(!two.try_acquire().await.unwrap());
        assert_eq!(two.holder().unwrap(), "one");
        one.release().await;
    }
    drop((one, two));
    api.close().await;
}

#[compio::test]
async fn test_release_leaves_the_lease_of_another() {
    let api = FakeApi::start().await;
    let (me, ctx) = (election(&api, "me"), CancellationToken::new());
    me.acquire_lease(&ctx).await.unwrap();
    api.put_lease("status", held_by("other"));
    me.release().await;
    assert_eq!(holder(&api), "other");

    api.delete_lease("status");
    me.release().await;
    assert!(api.lease("status").is_null());

    // It fails without a word to its caller: the Lease expires
    me.acquire_lease(&ctx).await.unwrap();
    api.fail(|_| Some(Fault::Cut));
    me.release().await;
    assert_eq!(holder(&api), "me");
    drop(me);
    api.close().await;
}

#[test]
fn test_jitter() {
    let period = Duration::from_secs(2);
    assert_eq!(jittered(period, 0.0), period);
    assert_eq!(jittered(period, 1.0), Duration::from_millis(4400));
    for _ in 0..100 {
        let ratio = random_ratio();
        assert!((0.0..=1.0).contains(&ratio), "{ratio}");
    }
}
