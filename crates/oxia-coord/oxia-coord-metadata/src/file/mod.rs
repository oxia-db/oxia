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

//! The provider on files, as Go's `metadata/provider/file`: a file for each document, and a lock on the one
//! of the status, which the coordinator that leads holds.
//!
//! It is for a coordinator that runs without Kubernetes. A Go coordinator reads what it writes, and waits for
//! the same lock.

mod config;
mod document_file;
mod file_provider;

pub use self::config::FileConfig;
pub use self::file_provider::FileProvider;
