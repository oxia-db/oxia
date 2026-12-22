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

//! The defaults of the options that the servers share.

/// The namespace of a request that names none.
pub const DEFAULT_NAMESPACE: &str = "default";

/// The port of the clients' calls by default.
pub const DEFAULT_PUBLIC_PORT: u16 = 6648;

/// The port of the calls between the nodes by default.
pub const DEFAULT_INTERNAL_PORT: u16 = 6649;
