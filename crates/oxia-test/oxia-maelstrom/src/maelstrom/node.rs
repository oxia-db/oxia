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

//! A node of a Maelstrom run, as Go's `node.go`. The coordinator node, `n1`,
//! is Go's node, which the Rust node starts in its place, as there is no Rust
//! coordinator yet (docs/rust/5-testing.md §3): the others each run a Rust
//! data server.

use std::io::{self, BufRead, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::thread;

use oxia_ctl::manifest::Manifest;
use oxia_rt::Runtime;
use oxia_server::config::Config;
use oxia_server::{CancellationToken, DataServer, Server, ServerConfig};
use roble::FileFs;
use tokio::sync::{mpsc, oneshot};

use crate::error::NodeError;
use crate::maelstrom::dispatcher::Dispatcher;
use crate::maelstrom::grpc_provider::GrpcProvider;
use crate::maelstrom::messages::{
    BaseMessageBody, EmptyResponse, Message, MsgType, Output, Parsed, parse_request,
};
use crate::maelstrom::replication_rpc_provider::ReplicationRpcProvider;

#[cfg(test)]
#[path = "../test/maelstrom/node.rs"]
mod tests;

/// The node that runs the coordinator.
pub const COORDINATOR_NODE: &str = "n1";

/// The instance that the data servers are bound to, before they start: the
/// Go coordinator of a Maelstrom run doesn't call their `Handshake`.
pub const INSTANCE_ID: &str = "maelstrom";

/// Runs the node on the messages of `input` until it ends, as Go's `run`,
/// writing its own to `writer`. It reads Maelstrom's `init` first, skipping
/// the messages before it. The coordinator node runs `coordinator`, Go's
/// node, with the same input and output. The others run a data server whose
/// data is in the subdirectory of `data_dir` of their node id.
///
/// It reads `init`, and runs the coordinator, without giving way to the other
/// tasks of the thread: a node has none then.
///
/// # Errors
///
/// If the input ends before `init`, if a message is malformed or can't be
/// taken, as an answer to no call, if the data server can't start or fails,
/// if a task of the node panics, or if the coordinator's process can't start or fails.
pub async fn run<W: Write + Send + 'static>(
    input: impl BufRead + Send + 'static,
    writer: W,
    data_dir: &Path,
    coordinator: &Path,
) -> Result<(), NodeError> {
    let mut lines = input.lines();
    let (line, init) = loop {
        let line = lines.next().ok_or(NodeError::NoInit)??;
        match parse_request(&line)? {
            (_, Parsed::Init(init), _) => break (line, init),
            (msg_type, ..) => {
                tracing::error!(%msg_type, "Unexpected request while waiting for init")
            }
        }
    };
    tracing::info!(this_node = init.body.node_id, all_nodes = ?init.body.node_ids, "Received init request");
    if init.body.node_id == COORDINATOR_NODE {
        return run_coordinator(coordinator, line, lines, writer);
    }

    let output = Arc::new(Output::new(&init.body.node_id, writer));
    let init_ok = Message::<EmptyResponse> {
        id: 0,
        src: init.body.node_id.clone(),
        dest: init.src,
        body: BaseMessageBody {
            msg_type: MsgType::Other("init_ok".to_owned()),
            msg_id: output.next_msg_id(),
            in_reply_to: Some(init.body.base.msg_id),
        },
    };
    output.send_response(&init_ok)?;

    let replication = ReplicationRpcProvider::new(Arc::clone(&output));
    let dir = data_dir.join(&init.body.node_id);
    let (sender, mut received) = mpsc::unbounded_channel();
    thread::spawn(move || lines.into_iter().try_for_each(|line| sender.send(line)));
    let ctx = CancellationToken::new();
    // A task that panics ends the node, with an error
    let (report, mut panicked) = oneshot::channel();
    let on_panic = ctx.clone();
    let runtime = Runtime::compio_reporting(move |message| {
        let _ = report.send(message);
        on_panic.cancel();
    });
    let server = start_data_server(ctx.clone(), &dir, &replication).await?;
    let internal = format!("127.0.0.1:{}", server.internal_port());
    let public = format!("127.0.0.1:{}", server.public_port());
    let grpc_provider = GrpcProvider::new(
        &runtime,
        Arc::clone(&output),
        &internal,
        &public,
        INSTANCE_ID,
    );
    let dispatcher = Dispatcher::new(&runtime, output, grpc_provider, replication);
    let dispatching = async {
        while let Some(line) = received.recv().await {
            let (msg_type, msg, proto) = parse_request(&line?)?;
            dispatcher.received_message(msg_type, msg, proto)?;
        }
        Ok(())
    };
    // A data server that fails cancels its context, and its close says why
    let served = ctx.run_until_cancelled(dispatching).await;
    let served = served.unwrap_or(Ok(()));
    let closed = server.close().await;
    if let Ok(message) = panicked.try_recv() {
        return Err(NodeError::Panicked(message));
    }
    served.and(closed.map_err(NodeError::Close))
}

/// Starts the data server of a node, in the context `ctx`, with its data in
/// `dir`, bound to [`INSTANCE_ID`], whose leaders reach their followers through
/// `replication`.
async fn start_data_server<W: Write + Send + 'static>(
    ctx: CancellationToken,
    dir: &Path,
    replication: &Arc<ReplicationRpcProvider<W>>,
) -> Result<Server, NodeError> {
    let mut config = Config::default();
    config.server.cores = 1;
    config.server.public.bind_address = "127.0.0.1:0".to_owned();
    config.server.internal.bind_address = "127.0.0.1:0".to_owned();
    config.storage.database.dir = dir.join("db");
    config.storage.wal.dir = dir.join("wal");
    config.feature_flags.authority_validation = Some(false);
    config.observability.metric.enabled = Some(false);
    let manifest = Manifest::open(FileFs, &config.storage.database.dir).await?;
    manifest.set_instance_id(INSTANCE_ID).await?;
    let replication = Arc::clone(replication);
    let config = ServerConfig::with_rpc(config, FileFs, move |_| replication.for_core());
    let started = Server::bootstrap(ctx, config).await;
    started.map_err(NodeError::Start)
}

/// Runs `coordinator`, Go's node, on `init` and the rest of the input, and
/// copies its output to `writer`, until it exits.
fn run_coordinator<W: Write>(
    coordinator: &Path,
    init: String,
    lines: impl Iterator<Item = io::Result<String>> + Send + 'static,
    mut writer: W,
) -> Result<(), NodeError> {
    let mut child = Command::new(coordinator)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut stdin = child.stdin.take().expect("piped");
    thread::spawn(move || {
        let lines = std::iter::once(Ok(init)).chain(lines).map_while(Result::ok);
        lines
            .into_iter()
            .try_for_each(|line| writeln!(stdin, "{line}"))
    });
    let stdout = child.stdout.take().expect("piped");
    for line in io::BufReader::new(stdout).lines() {
        writeln!(writer, "{}", line?)?;
        writer.flush()?;
    }
    let status = child.wait()?;
    if status.success() {
        Ok(())
    } else {
        Err(NodeError::Coordinator(status))
    }
}

/// The directory of the data of the nodes of the Maelstrom run that started
/// this process, under `temp_dir`: Maelstrom runs every node of a run from
/// one process, so a node that a nemesis restarts opens its data again,
/// while two runs share none.
#[must_use]
pub fn data_dir(temp_dir: &Path) -> PathBuf {
    temp_dir
        .join("oxia-maelstrom")
        .join(std::os::unix::process::parent_id().to_string())
}
