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

//! The connections of a core to the servers that it calls, one for each
//! target, as Go's `common/rpc/client_pool.go`.
//!
//! Go's pool gives a client of each service of Oxia's. The services are
//! generated in Go, and not in Rust, so this one gives the connection, on
//! which the caller makes the calls of the service. Only the services that
//! the Rust code calls have a getter yet.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt;
use std::rc::{Rc, Weak};
use std::time::Duration;

use oxia_runtime::Runtime;

use crate::rpc::connection::{Connection, ConnectionFailureCallback, Dialer, TcpDialer};
use crate::rpc::grpc::Status;
use crate::rpc::metadata::MetadataValueSupplier;
use crate::security::ClientTlsConfig;

#[cfg(test)]
mod tests;

/// The deadline of a call that has no other: Go's `DefaultRpcTimeout`.
pub const DEFAULT_RPC_TIMEOUT: Duration = Duration::from_secs(30);

/// The connections of a core, by target, as Go's `ClientPool`.
///
/// A connection that the checks of its server's health break leaves the pool,
/// and the next getter of its target makes another. Dropped, the pool closes
/// the connections that no call holds.
pub struct ClientPool {
    runtime: Runtime,
    /// Ordered by target, and not hashed: closing the connections wakes their
    /// tasks in this order, which a simulation must replay.
    connections: Rc<RefCell<BTreeMap<String, Rc<Connection>>>>,
    tls: Option<ClientTlsConfig>,
    metadata: Option<MetadataValueSupplier>,
    dialer: Rc<dyn Dialer>,
}

impl fmt::Debug for ClientPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientPool")
            .field("connections", &self.connections.borrow().len())
            .finish_non_exhaustive()
    }
}

impl ClientPool {
    /// A pool of connections, on `runtime`, that dial with `tls`, as Go's
    /// `NewClientPool`, and whose calls each carry the metadata of `metadata`
    /// too, as with `MetadataInjectionDialOptions`. The authentication of the
    /// calls, which the data server's pools don't have, isn't ported.
    #[must_use]
    pub fn new(
        runtime: &Runtime,
        tls: Option<ClientTlsConfig>,
        metadata: Option<MetadataValueSupplier>,
    ) -> Self {
        ClientPool {
            runtime: runtime.clone(),
            connections: Rc::default(),
            tls,
            metadata,
            dialer: Rc::new(TcpDialer),
        }
    }

    /// The pool, whose connections reach their servers through `dialer`, in
    /// place of [`TcpDialer`], as grpc-go's `WithContextDialer`.
    #[must_use]
    pub fn with_dialer(mut self, dialer: Rc<dyn Dialer>) -> Self {
        self.dialer = dialer;
        self
    }

    /// Closes every connection of the pool, as Go's `Close`.
    pub fn close(&self) {
        let connections = self.connections.take();
        for connection in connections.values() {
            connection.close();
        }
    }

    /// The connection to `target`, for the calls of the health service, as
    /// Go's `GetHealthRpc`.
    ///
    /// # Errors
    ///
    /// As [`replication_rpc`](Self::replication_rpc).
    pub fn health_rpc(&self, target: &str) -> Result<Rc<Connection>, Status> {
        self.get_connection_from_pool(target)
    }

    /// The connection to `target`, for the calls of the replication service,
    /// `replication.OxiaLogReplication`, as Go's `GetReplicationRpc`. It
    /// dials the target when a call first needs it.
    ///
    /// # Errors
    ///
    /// `InvalidArgument` for a target that isn't `host:port`.
    pub fn replication_rpc(&self, target: &str) -> Result<Rc<Connection>, Status> {
        self.get_connection_from_pool(target)
    }

    fn get_connection_from_pool(&self, target: &str) -> Result<Rc<Connection>, Status> {
        if let Some(connection) = self.connections.borrow().get(target) {
            return Ok(Rc::clone(connection));
        }
        let connection = Connection::new(
            &self.runtime,
            target,
            self.tls.clone(),
            self.metadata.clone(),
            self.remove_connection_callback(),
            Rc::clone(&self.dialer),
        )?;
        let mut connections = self.connections.borrow_mut();
        connections.insert(target.to_owned(), Rc::clone(&connection));
        Ok(connection)
    }

    /// What a connection calls once it is broken: Go's `removeConnection`.
    fn remove_connection_callback(&self) -> ConnectionFailureCallback {
        let connections = Rc::downgrade(&self.connections);
        Rc::new(move |target| remove_connection(&connections, target))
    }
}

/// Removes the connection to `target` from `connections`, and closes it, as
/// Go's `removeConnection`.
fn remove_connection(connections: &Weak<RefCell<BTreeMap<String, Rc<Connection>>>>, target: &str) {
    let Some(connections) = connections.upgrade() else {
        return;
    };
    let removed = connections.borrow_mut().remove(target);
    if let Some(connection) = removed {
        connection.close();
    }
}
