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

use std::net::TcpListener;

use oxia_tls::TlsOptions;

use super::*;

#[compio::test]
async fn test_grpc_server_new() {
    let config = GrpcPortConfig {
        bind_address: "127.0.0.1:0".to_owned(),
        auth: AuthOptions {
            enabled: Some(true),
            ..AuthOptions::default()
        },
        ..GrpcPortConfig::default()
    };
    let server = GrpcServer::new("test", &config).await.unwrap();
    assert!(server.address.ip().is_loopback());
    assert!(server.tls.is_none());
    assert_eq!(server.authentication, config.auth);
    assert_eq!(
        format!("{server:?}"),
        "GrpcServer { address: 127.0.0.1:0, .. }"
    );
}

/// The error of an address that is taken names the port.
#[compio::test]
async fn test_grpc_server_new_on_a_taken_address() {
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let bind_address = taken.local_addr().unwrap().to_string();
    let config = GrpcPortConfig {
        bind_address: bind_address.clone(),
        ..GrpcPortConfig::default()
    };
    let error = GrpcServer::new("test", &config).await.unwrap_err();
    assert!(
        matches!(error, GrpcServerError::BindFailed { .. }),
        "{error:?}"
    );
    let expected = format!("failed to start the test server on {bind_address}: ");
    assert!(error.to_string().starts_with(&expected), "{error}");
}

#[compio::test]
async fn test_grpc_server_new_without_its_certificate() {
    let config = GrpcPortConfig {
        bind_address: "127.0.0.1:0".to_owned(),
        tls: TlsOptions {
            enabled: Some(true),
            ..TlsOptions::default()
        },
        ..GrpcPortConfig::default()
    };
    let error = GrpcServer::new("test", &config).await.unwrap_err();
    assert!(matches!(error, GrpcServerError::TlsInvalid(_)), "{error:?}");
}
