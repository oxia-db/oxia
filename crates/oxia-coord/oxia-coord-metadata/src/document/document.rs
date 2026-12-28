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
use buffa::json::{JsonParseOptions, with_json_parse_options};
use oxia_proto::io::oxia::proto::v1::{ClusterConfiguration, ClusterStatus};
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::{read, write};
use crate::error::MetadataError;

#[cfg(test)]
#[path = "../test/document/document.rs"]
mod tests;

/// Which of the two documents of the coordinator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DocumentKind {
    /// The cluster configuration, which the operators maintain.
    Configuration,
    /// The cluster status, which the coordinator that leads writes.
    Status,
}

/// A document of the coordinator, which every provider stores as YAML, as the codecs of
/// `oxiad/common/metadata/codec` do in Go.
pub trait Document:
    Message + Serialize + DeserializeOwned + Clone + Debug + Default + PartialEq + 'static
{
    /// Which one it is.
    const KIND: DocumentKind;

    /// The document that `yaml` holds, with the values that Go reads, whatever wrote it: either naming of
    /// the fields, enums by name or by number, and integers in quotes or not. A field, or the name of an
    /// enum value, that this version doesn't know is ignored.
    ///
    /// # Errors
    ///
    /// It isn't the document. An empty `yaml` isn't either, as in Go: an empty configuration would drain
    /// every data server, and delete every namespace.
    fn from_yaml(yaml: &str) -> Result<Self, MetadataError> {
        let options = JsonParseOptions::new().ignore_unknown_enum_values(true);
        read::yaml_to_json(yaml)
            .and_then(|json| {
                with_json_parse_options(&options, || serde_json::from_value(json.into()))
                    .map_err(|error| error.to_string())
            })
            .map_err(invalid::<Self>)
    }

    /// The document as YAML, which Go reads back as the same one.
    ///
    /// # Errors
    ///
    /// The message has no YAML, which no message is known to be.
    fn to_yaml(&self) -> Result<String, MetadataError>;
}

impl Document for ClusterConfiguration {
    const KIND: DocumentKind = DocumentKind::Configuration;

    fn to_yaml(&self) -> Result<String, MetadataError> {
        write::to_yaml(self).map_err(invalid::<Self>)
    }
}

impl Document for ClusterStatus {
    const KIND: DocumentKind = DocumentKind::Status;

    fn to_yaml(&self) -> Result<String, MetadataError> {
        write::status_to_json(self)
            // coverage-ignore: every status has a JSON
            .map_err(|error| error.to_string())
            .and_then(|json| write::to_yaml(&write::IntegerKeys(&json)))
            .map_err(invalid::<Self>)
    }
}

fn invalid<D: Document>(reason: String) -> MetadataError {
    MetadataError::DocumentInvalid {
        kind: D::KIND,
        reason,
    }
}
