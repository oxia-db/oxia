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

use http::HeaderMap;
use oxia_coord_metadata::{MemoryProvider, MetadataProvider};
use oxia_rpc::client::ClientStream;

use super::*;
use crate::tests::fixtures::{Fixture, check_health, serving_status};

/// Both ports say that a standby serves, as its admin service does: it sends the admins on. They know no
/// other service.
#[compio::test]
async fn test_health_of_a_standby() {
    let fixture = Fixture::new();
    let other = MemoryProvider::new(&fixture.store, "other");
    other.become_leader().await.unwrap();
    let standby = fixture.boot().await;

    for client in [&standby.public, &standby.internal] {
        assert_eq!(
            check_health(client, "").await.unwrap(),
            ServingStatus::SERVING
        );
        let unknown = check_health(client, "oxia-readiness").await.unwrap_err();
        assert_eq!(unknown.code(), Code::NotFound);
        assert_eq!(unknown.message(), "unknown service");
        let request = HealthListRequest::default().encode_to_bytes();
        let path = "/grpc.health.v1.Health/List";
        let listed = client.invoke(path, request, HeaderMap::new(), None).await;
        let listed = HealthListResponse::decode_from_slice(&listed.unwrap()).unwrap();
        let statuses = listed.statuses.iter();
        let statuses = statuses.map(|(name, health)| (name.as_str(), health.status));
        let expected = [("", ServingStatus::SERVING.into())];
        assert!(statuses.eq(expected), "{:?}", listed.statuses);
    }
    standby.close().await.unwrap();
}

/// The watches hear that the coordinator closes, and end.
#[compio::test]
async fn test_health_watch_ends_as_the_coordinator_closes() {
    let fixture = Fixture::new();
    let coordinator = fixture.boot().await;
    let path = "/grpc.health.v1.Health/Watch";
    let watch = async |service: &str| {
        let watch = coordinator.internal.open(path, HeaderMap::new(), None);
        let watch = watch.await.unwrap();
        let request = HealthCheckRequest {
            service: service.to_owned(),
            ..Default::default()
        };
        let request = request.encode_to_bytes();
        watch.send_last_message(request).await.unwrap();
        watch
    };
    let next = async |watch: &ClientStream| {
        let message = watch.message().await.unwrap();
        message.map(|message| serving_status(&message))
    };
    let known = watch("").await;
    let unknown = watch("other").await;
    assert_eq!(next(&known).await, Some(ServingStatus::SERVING));
    assert_eq!(next(&unknown).await, Some(ServingStatus::SERVICE_UNKNOWN));

    coordinator.ctx.cancel();
    assert_eq!(next(&known).await, Some(ServingStatus::NOT_SERVING));
    assert_eq!(next(&known).await, None);
    assert_eq!(next(&unknown).await, None);
    coordinator.close().await.unwrap();
}

/// Until its ports stop, a coordinator that closes says so to each probe, and to no new watch.
#[compio::test]
async fn test_health_of_a_coordinator_that_closes() {
    let ctx = CancellationToken::new();
    ctx.cancel();
    let service = HealthService::new(ctx);
    let request = || {
        let request = HealthCheckRequest::default().encode_to_bytes();
        Request::new(RequestView::<HealthCheckRequest>::decode(request).unwrap())
    };
    let checked = service.check(request()).await.unwrap();
    let status = serving_status(checked.get_ref());
    assert_eq!(status, ServingStatus::NOT_SERVING);

    let refused = service.watch(request()).await.err().unwrap();
    let expected = Some(ProtocolError::ResourceUnavailable);
    assert_eq!(ProtocolError::from_status(&refused), expected);
}
