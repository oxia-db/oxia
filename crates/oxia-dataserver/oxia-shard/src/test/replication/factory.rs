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

use oxia_tls::TlsOptions;

use super::*;

/// Each provider is made with the TLS of the factory and the instance of its slot.
#[test]
fn test_replication_provider_factory_make() {
    let factory =
        ReplicationProviderFactory::new(|tls, instance_id| Rc::new((tls.is_some(), instance_id())));
    let make = |factory: &ReplicationProviderFactory<(bool, String)>, id: &'static str| {
        factory.make(Box::new(|| id.to_owned()))
    };
    assert_eq!(*make(&factory, "a"), (false, "a".to_owned()));

    let tls = TlsOptions {
        enabled: Some(true),
        insecure_skip_verify: true,
        ..TlsOptions::default()
    };
    let factory = factory.with_tls(tls.try_into_client_tls_conf().unwrap());
    assert_eq!(*make(&factory, "b"), (true, "b".to_owned()));
    assert_eq!(*make(&factory, "c"), (true, "c".to_owned()));
}

/// The one of a server without another calls the followers by gRPC, without TLS.
#[test]
fn a_factory_makes_grpc_providers() {
    let factory = ReplicationProviderFactory::default();
    let shown = format!("{factory:?}");
    assert_eq!(shown, "ReplicationProviderFactory { has_tls: false, .. }");
}
