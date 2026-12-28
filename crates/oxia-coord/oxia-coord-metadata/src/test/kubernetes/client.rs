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

use super::*;
use crate::kubernetes::tests::{FakeApi, Fault, NAMESPACE};

fn client(api: &FakeApi) -> Client {
    Client::try_new(api.server.clone(), NAMESPACE).unwrap()
}

fn text<T: std::fmt::Debug>(result: Result<T, MetadataError>) -> String {
    result.unwrap_err().to_string()
}

#[compio::test]
async fn test_client_reads_the_token_again() {
    let api = FakeApi::start().await;
    let client = client(&api);
    assert!(client.config_map("config").await.unwrap().is_none());

    api.set_token("rotated");
    let error = text(client.config_map("config").await);
    assert!(error.contains("401 Unauthorized: Unauthorized"), "{error}");
    api.dir.write("token", "rotated");
    assert!(client.config_map("config").await.unwrap().is_none());

    std::fs::remove_file(&api.server.token_file).unwrap();
    let error = text(client.config_map("config").await);
    assert!(error.contains("token"), "{error}");
    drop(client);
    api.close().await;
}

#[compio::test]
async fn test_client_checks_the_certificate() {
    let api = FakeApi::start().await;
    let mut server = api.server.clone();
    server.ca_file = api
        .dir
        .write("other.crt", &oxia_tls::tests::self_signed("other").0);
    let client = Client::try_new(server.clone(), NAMESPACE).unwrap();
    let error = text(client.config_map("config").await);
    // With the cause, which hyper leaves out
    assert!(error.contains("invalid peer certificate"), "{error}");
    assert_eq!(api.requests("GET"), 0);

    server.ca_file = api.dir.path("missing.crt");
    text(Client::try_new(server, NAMESPACE));
    drop(client);
    api.close().await;
}

#[compio::test]
async fn test_client_reports_what_the_server_says() {
    let api = FakeApi::start().await;
    let client = client(&api);
    let forbidden = r#"{"kind": "Status", "message": "configmaps \"config\" is forbidden"}"#;
    api.fail(move |_| Some(Fault::Answer(403, forbidden)));
    let error = text(client.config_map("config").await);
    assert!(
        error.contains("/configmaps/config: 403 Forbidden: configmaps \"config\" is forbidden"),
        "{error}"
    );
    let error = text(client.watch_config_map("config").await);
    assert!(error.contains("403 Forbidden"), "{error}");

    // Something in front of the API server
    api.fail(|_| Some(Fault::Answer(502, "<html>")));
    let error = text(client.lease("status").await);
    assert!(error.contains("502 Bad Gateway"), "{error}");
    api.fail(|_| Some(Fault::Answer(200, "<html>")));
    let error = text(client.lease("status").await);
    assert!(error.contains("expected value"), "{error}");
    drop(client);
    api.close().await;
}

/// A `ConfigMap` is created once, and stored for the version that it has. The annotations go with the data, and what
/// others added stays.
#[compio::test]
async fn test_client_stores_a_config_map_for_its_version() {
    let api = FakeApi::start().await;
    let client = client(&api);
    let (by_a, by_b) = (json!({"by": "a"}), json!({"by": "b"}));
    let created = client.create_config_map("config", &by_a, "key", "1");
    let first = created.await.unwrap().unwrap();
    let again = client.create_config_map("config", &by_b, "key", "2");
    assert_eq!(again.await.unwrap(), None);

    let applied = client.apply_config_map("config", &first, &by_b, "other", "2");
    let second = applied.await.unwrap().unwrap();
    assert_ne!(second, first);
    let outdated = client.apply_config_map("config", &first, &by_a, "key", "3");
    assert_eq!(outdated.await.unwrap(), None);

    let stored = client.config_map("config").await.unwrap().unwrap();
    assert_eq!(stored.metadata.resource_version, second);
    assert_eq!((&*stored.data["key"], &*stored.data["other"]), ("1", "2"));
    assert_eq!(api.config_map("config")["metadata"]["annotations"], by_b);
    drop(client);
    api.close().await;
}

#[compio::test]
async fn test_client_limits_the_time_of_a_request() {
    let api = FakeApi::start().await;
    let client = client(&api);
    api.fail(|_| Some(Fault::Hang));
    let call = Call::get(client.leases.clone());
    let answered = client.call(call, Duration::from_millis(50)).await;
    assert!(answered.is_err_and(|error| error.to_string().contains("GET https://")));

    // The next one has a connection of its own
    api.heal();
    assert!(client.lease("status").await.unwrap().is_none());
    drop(client);
    api.close().await;
}

#[compio::test]
async fn test_client_survives_a_cut_connection() {
    let api = FakeApi::start().await;
    let client = client(&api);
    api.fail(|_| Some(Fault::Cut));
    text(client.lease("status").await);
    api.heal();
    assert!(client.lease("status").await.unwrap().is_none());
    drop(client);
    api.close().await;
}

/// The names come from the configuration, where an operator may write anything.
#[compio::test]
async fn test_client_takes_any_name() {
    let api = FakeApi::start().await;
    for name in ["", " ", "a b", "../x", "ü|^\"<>`{}[]\\%", "\n", "?", "#"] {
        let client = Client::try_new(api.server.clone(), name).unwrap();
        let _ = client.config_map(name).await;
        drop(client);
    }
    let mut server = api.server.clone();
    for address in ["", "https://", "nowhere", "https://127.0.0.1:x"] {
        server.address = address.to_owned();
        let client = Client::try_new(server.clone(), NAMESPACE).unwrap();
        text(client.config_map("config").await);
    }
    api.close().await;
}
