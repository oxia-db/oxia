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

use oxia_async::Tasks;
use oxia_rt::{spawn, timeout};
use serde_json::json;

use super::*;
use crate::kubernetes::tests::{FakeApi, Fault, NAMESPACE, eventually};

const WATCH: &str = "GET /api/v1/namespaces/ns/configmaps";

fn client(api: &FakeApi) -> Client {
    Client::try_new(api.server.clone(), NAMESPACE).unwrap()
}

/// Go's TestWatchConfigMapSignalsChanges.
#[compio::test]
async fn test_watch_config_map_signals_changes() {
    let api = FakeApi::start().await;
    let client = client(&api);
    let mut watch = client.watch_config_map("config").await.unwrap();
    api.put_config_map("other", json!({}));

    api.put_config_map("config", json!({"config.yaml": "a"}));
    assert_eq!(watch.next().await.unwrap(), Some(()));
    api.put_config_map("config", json!({"config.yaml": "b"}));
    assert_eq!(watch.next().await.unwrap(), Some(()));
    api.delete_config_map("config");
    assert_eq!(watch.next().await.unwrap(), Some(()));
    let quiet = timeout(std::time::Duration::from_millis(50), watch.next()).await;
    assert!(quiet.is_err());
    drop((watch, client));
    api.close().await;
}

#[compio::test]
async fn test_watch_config_map_starts_with_what_is_there() {
    let api = FakeApi::start().await;
    api.put_config_map("config", json!({}));
    let client = client(&api);
    let mut watch = client.watch_config_map("config").await.unwrap();
    assert_eq!(watch.next().await.unwrap(), Some(()));
    drop((watch, client));
    api.close().await;
}

/// Go's TestWatchConfigMapClosesOnErrorEvent.
#[compio::test]
async fn test_watch_config_map_closes_on_error_event() {
    let api = FakeApi::start().await;
    let client = client(&api);
    let mut watch = client.watch_config_map("config").await.unwrap();
    let expired = r#"{"type":"ERROR","object":{"kind":"Status","message":"too old","code":410}}"#;
    api.send_event("config", Some(expired));
    let error = watch.next().await.unwrap_err().to_string();
    assert!(error.contains("too old"), "{error}");

    let mut watch = client.watch_config_map("config").await.unwrap();
    api.send_event("config", Some("<html>"));
    watch.next().await.unwrap_err();
    drop((watch, client));
    api.close().await;
}

/// Go's TestWatchConfigMapClosesWhenWatchEnds.
#[compio::test]
async fn test_watch_config_map_closes_when_watch_ends() {
    let api = FakeApi::start().await;
    let client = client(&api);
    let mut watch = client.watch_config_map("config").await.unwrap();
    api.send_event("config", None);
    assert_eq!(watch.next().await.unwrap(), None);
    drop((watch, client));
    api.close().await;
}

/// The worker, its context, and what it notifies.
fn start(api: &FakeApi) -> (Tasks, Rc<Notify>) {
    let (tasks, changed) = (Tasks::new(CancellationToken::new()), Rc::default());
    let name = "config".to_owned();
    let (ctx, client) = (tasks.ctx().clone(), Rc::new(client(api)));
    tasks.spawn(watch_config(ctx, client, name, Rc::clone(&changed)));
    (tasks, changed)
}

#[compio::test]
async fn test_watch_config_opens_the_watch_again() {
    let api = FakeApi::start().await;
    let (tasks, changed) = start(&api);
    // Each watch counts as a change, as the ConfigMap may have changed before
    changed.notified().await;
    api.send_event("config", None);
    changed.notified().await;
    assert_eq!(api.requests(WATCH), 2);

    api.send_event(
        "config",
        Some(r#"{"type":"ERROR","object":{"message":"too old"}}"#),
    );
    changed.notified().await;
    assert_eq!(api.requests(WATCH), 3);

    api.put_config_map("config", json!({}));
    changed.notified().await;
    assert_eq!(api.requests(WATCH), 3);
    tasks.close().await;
    api.close().await;
}

/// Go's TestWatchConfigMapReturnsWatchError.
#[compio::test]
async fn test_watch_config_map_returns_watch_error() {
    let api = FakeApi::start().await;
    api.fail(|_| Some(Fault::Answer(500, "")));
    let error = client(&api).watch_config_map("config").await.unwrap_err();
    assert!(error.to_string().contains("500"), "{error}");

    // The worker goes on until the API server answers
    let (tasks, changed) = start(&api);
    eventually(|| api.requests(WATCH) >= 3).await;
    api.heal();
    changed.notified().await;
    tasks.close().await;
    api.close().await;
}

/// Go's TestWatchConfigMapClosesOnCancel: wherever the worker waits.
#[compio::test]
async fn test_watch_config_map_closes_on_cancel() {
    let api = FakeApi::start().await;
    // For the events
    let (tasks, changed) = start(&api);
    changed.notified().await;
    tasks.close().await;

    // For the watch to open
    api.fail(|_| Some(Fault::Hang));
    let (tasks, _changed) = start(&api);
    eventually(|| api.requests(WATCH) == 2).await;
    tasks.close().await;

    // Between two watches
    api.fail(|_| Some(Fault::Answer(500, "")));
    let (tasks, _changed) = start(&api);
    eventually(|| api.requests(WATCH) >= 5).await;
    let closed = spawn(async move { tasks.close().await });
    closed.await.unwrap();
    api.close().await;
}
