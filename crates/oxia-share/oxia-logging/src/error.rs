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

//! Why a level of the logs isn't one.

/// What [`parse_log_level`](crate::parse_log_level) returns for a name that no level has.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("unknown log level ({0}): use one of debug, info, warn or error")]
pub struct UnknownLogLevel(pub(crate) String);
