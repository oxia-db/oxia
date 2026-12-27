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
//! What a document is: a message of `metadata.proto`, which is stored as YAML.

use std::fmt::Debug;

use buffa::Message;
use oxia_proto::io::oxia::proto::v1::{ClusterConfiguration, ClusterStatus};
use serde::Serialize;
use serde::de::DeserializeOwned;

/// Which of the two documents of the coordinator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DocumentKind {
    /// The cluster configuration, which the operators maintain.
    Configuration,
    /// The cluster status, which the coordinator that leads writes.
    Status,
}

/// A document of the coordinator.
pub trait Document:
    Message + Serialize + DeserializeOwned + Clone + Debug + Default + PartialEq + 'static
{
    /// Which one it is.
    const KIND: DocumentKind;
}

impl Document for ClusterConfiguration {
    const KIND: DocumentKind = DocumentKind::Configuration;
}

impl Document for ClusterStatus {
    const KIND: DocumentKind = DocumentKind::Status;
}
