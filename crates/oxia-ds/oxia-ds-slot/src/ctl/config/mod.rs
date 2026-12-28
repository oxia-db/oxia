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

//! How the server follows the file of its configuration, if it comes from one. A task of the ctl slot
//! watches it until the server closes (`watch`), as a change of it is one of the whole server.
//!
//! The level of the logs applies while the server runs. The rest waits until it starts again, which a
//! warning says.

mod watch;

pub(super) use self::watch::watch_config;
