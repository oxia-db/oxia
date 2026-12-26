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

//! Why a node stopped.

use std::io;

use oxia_ctl::error::CtlError;
use oxia_server::error::DataServerError;

use crate::error::{DispatchError, MessageError};

/// Why a node stopped.
#[derive(Debug, thiserror::Error)]
pub enum NodeError {
    /// The input ended before Maelstrom's `init`.
    #[error("no init received")]
    NoInit,
    /// A message couldn't be read or written.
    #[error(transparent)]
    Message(#[from] MessageError),
    /// The node can't go on with a message.
    #[error(transparent)]
    Dispatch(#[from] DispatchError),
    /// The input couldn't be read, or the coordinator's process run.
    #[error("{0}")]
    Io(#[from] io::Error),
    /// The coordinator's process failed.
    #[error("the coordinator node failed: {0}")]
    Coordinator(std::process::ExitStatus),
    /// The data server couldn't be bound to its instance.
    #[error("failed to create dataserver manifest: {0}")]
    Manifest(#[from] CtlError),
    /// The data server couldn't start.
    #[error("failed to start dataserver: {0}")]
    Start(#[source] DataServerError),
    /// The data server stopped with an error.
    #[error("the dataserver failed: {0}")]
    Close(#[source] DataServerError),
    /// A task of the node panicked, with this message.
    #[error("a task of the node panicked: {0}")]
    Panicked(String),
}
