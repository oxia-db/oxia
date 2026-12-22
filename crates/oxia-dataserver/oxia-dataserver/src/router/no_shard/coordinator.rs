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

//! What the coordinator asks of the whole server, on the control thread: it
//! tells every core what changes.

use std::cell::OnceCell;
use std::rc::Rc;
use std::sync::Arc;

use buffa::Message;
use oxia_dscp::assignment::Assignments;
use oxia_dscp::manifest::{Manifest, ManifestError};
use oxia_dscp::no_shard::CoordinatorRequest;
use oxia_error::Status;
use oxia_proto::io::oxia::proto::v1::ShardAssignments;
use roble::Fs;
use tokio::sync::oneshot;

use crate::router::inbox::{Inbox, Sender, ToCore};
use crate::router::method::decode_status;

/// Serves the `requests` of the coordinator, on the control thread, which owns
/// the `manifest`, until nothing can send one. It tells the `cores` of the
/// server, all of them, what changes, and keeps `instance_id`, the control
/// thread's copy of the id that the server is bound to, which it sets before
/// it tells the cores.
///
/// It takes one request at a time. So the cores get the assignments in one
/// order, and end up with the same, when two coordinators push them at once.
pub async fn serve_coordinator<F: Fs>(
    mut requests: Inbox<CoordinatorRequest>,
    mut manifest: Manifest<F>,
    cores: Vec<Sender<ToCore>>,
    instance_id: Rc<OnceCell<String>>,
) {
    // A call that has ended meanwhile doesn't wait for its answer
    while let Some(request) = requests.next().await {
        match request {
            CoordinatorRequest::Assign { message, answer } => {
                let _ = answer.send(assign(&message, &cores));
            }
            CoordinatorRequest::Bind {
                instance_id: bound_id,
                answer,
            } => {
                let bound = bind(&mut manifest, &bound_id, &cores, &instance_id).await;
                let _ = answer.send(bound);
            }
        }
    }
}

/// Gives the `cores` the assignments of `message`, as Go's
/// `updateShardAssignment`.
fn assign(message: &[u8], cores: &[Sender<ToCore>]) -> Result<(), Status> {
    let message = ShardAssignments::decode_from_slice(message).map_err(decode_status)?;
    let assignments = Arc::new(Assignments::from(message));
    if tracing::enabled!(tracing::Level::DEBUG) {
        tracing::debug!(?assignments, "Update shard assignments.");
    } else {
        tracing::info!("Update shard assignments.");
    }
    for core in cores {
        core.send(ToCore::Assignments(Arc::clone(&assignments)));
    }
    Ok(())
}

/// Binds the server to the instance `instance_id`, and returns whether this
/// request bound it, once every one of the `cores` knows: the calls that
/// follow carry the id, those of the coordinator and those of the leaders on
/// other servers, and any core may get them.
async fn bind<F: Fs>(
    manifest: &mut Manifest<F>,
    instance_id: &str,
    cores: &[Sender<ToCore>],
    copy: &OnceCell<String>,
) -> Result<bool, ManifestError> {
    let bound = manifest.set_instance_id(instance_id).await?;
    if bound {
        copy.set(instance_id.to_owned())
            .expect("a server is bound once");
        for core in cores {
            let (done, told) = oneshot::channel();
            core.send(ToCore::Bound {
                instance_id: instance_id.to_owned(),
                done,
            });
            // Fails for a core that has stopped, which gets no more calls
            let _ = told.await;
        }
    }
    Ok(bound)
}
