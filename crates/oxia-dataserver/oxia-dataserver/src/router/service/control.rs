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

use std::cell::OnceCell;
use std::rc::Rc;

use oxia_error::{Code, Status};
use oxia_rpc::grpc_server::{Call, Service};
use oxia_rpc::grpcmetrics::RpcType;
use tokio::sync::watch;

use super::service::{register, request_message, rpc_type, status_of};
use crate::router::health;
use crate::router::inbox::Sender;
use crate::router::method::{self, Port, ShardIn};
use crate::router::no_shard::{self, CoordinatorRequest};
use crate::router::{Route, route_internal};

/// Whether the call of `path` on the internal port crosses from the core that
/// accepted it to the control thread: a call of the coordinator for no shard,
/// `PushShardAssignments`, `Handshake` or `GetInfo`.
#[must_use]
pub fn crosses_to_control(path: &str) -> bool {
    method::find(Port::Internal, path)
        .is_ok_and(|method| method.shard == ShardIn::None && method.service != health::SERVICE)
}

/// The router of the calls that cross to the control thread
/// ([`crosses_to_control`]), on that thread: it checks them as a core does,
/// and serves them with the control plane.
#[derive(Debug)]
pub struct ControlRouter {
    /// To the task of the control thread that binds the server and applies
    /// the assignments.
    coordinator: Sender<CoordinatorRequest>,
    /// The id of the instance that the server is bound to, once it is.
    instance_id: Rc<OnceCell<String>>,
    /// Ends once the server closes, which ends the streams of the
    /// assignments.
    closed: watch::Receiver<()>,
}

impl ControlRouter {
    /// The router of the calls that cross to the control thread, which serves
    /// `coordinator`'s requests. `instance_id` is the id of the instance that
    /// the server is bound to once it is, and `closed` ends once the server
    /// closes: once its sender is dropped.
    #[must_use]
    pub fn new(
        coordinator: Sender<CoordinatorRequest>,
        instance_id: Rc<OnceCell<String>>,
        closed: watch::Receiver<()>,
    ) -> Self {
        register(Port::Internal);
        ControlRouter {
            coordinator,
            instance_id,
            closed,
        }
    }
}

impl Service for ControlRouter {
    fn rpc_type(&self, method: &str) -> Option<RpcType> {
        rpc_type(Port::Internal, method)
    }

    async fn call(&self, mut call: Call) -> Status {
        let found = async {
            let method = method::find(Port::Internal, call.method())?;
            let message = request_message(method, &mut call.requests).await?;
            let instance_id = self.instance_id.get().map(String::as_str);
            let route = route_internal(method, call.metadata(), message.as_deref(), instance_id)?;
            Ok::<_, Status>((method, route, message))
        };
        match found.await {
            Ok((method, Route::NoShard, message)) => {
                let message = message.unwrap_or_default();
                let mut closed = self.closed.clone();
                let closed = async move {
                    // Ends once the sender is dropped: none is ever sent
                    let _ = closed.changed().await;
                };
                let served =
                    no_shard::serve_control(method, &message, &self.coordinator, closed, call);
                status_of(served.await)
            }
            Ok((method, Route::Shard { .. }, _)) => Status::new(
                Code::Unavailable,
                format!("oxia: {} is served by the data plane", method.name),
            ),
            Err(status) => status,
        }
    }
}
