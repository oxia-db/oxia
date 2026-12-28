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

//! What makes the replication provider of each data slot.

use std::fmt;
use std::rc::Rc;
use std::sync::Arc;

use oxia_tls::ClientTlsConfig;

use super::{GrpcReplicationProvider, InstanceIdSource};

#[cfg(test)]
#[path = "../test/replication/factory.rs"]
mod tests;

type NewReplicationProvider<R> =
    dyn Fn(Option<ClientTlsConfig>, InstanceIdSource) -> Rc<R> + Send + Sync;

/// Makes the [`ReplicationProvider`](super::ReplicationProvider) of the leaders of each data slot,
/// on the thread of the slot, with the TLS that they all have.
pub struct ReplicationProviderFactory<R> {
    new: Arc<NewReplicationProvider<R>>,
    tls: Option<ClientTlsConfig>,
}

impl Default for ReplicationProviderFactory<GrpcReplicationProvider> {
    /// The factory of the providers whose calls are gRPC's.
    fn default() -> Self {
        ReplicationProviderFactory::new(GrpcReplicationProvider::new)
    }
}

impl<R> ReplicationProviderFactory<R> {
    /// A factory that makes each provider with `new`, such as [`GrpcReplicationProvider::new`],
    /// without a TLS yet.
    pub fn new(
        new: impl Fn(Option<ClientTlsConfig>, InstanceIdSource) -> Rc<R> + Send + Sync + 'static,
    ) -> Self {
        ReplicationProviderFactory {
            new: Arc::new(new),
            tls: None,
        }
    }

    /// The same factory, whose providers call over `tls`, or without one.
    #[must_use]
    pub fn with_tls(&self, tls: Option<ClientTlsConfig>) -> Self {
        ReplicationProviderFactory {
            new: Arc::clone(&self.new),
            tls,
        }
    }

    /// Makes the provider of a slot, whose calls name the instance of `instance_id`.
    #[must_use]
    pub fn make(&self, instance_id: InstanceIdSource) -> Rc<R> {
        (self.new)(self.tls.clone(), instance_id)
    }
}

impl<R> fmt::Debug for ReplicationProviderFactory<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReplicationProviderFactory")
            .field("has_tls", &self.tls.is_some())
            .finish_non_exhaustive()
    }
}
