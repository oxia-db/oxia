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

//! The files of the Oxia servers: the watch of one that others change while they run, from Go's
//! `oxiad/common/file`, the content of one, read and replaced whole, from its `common/commonio`, and
//! whether two directories are the same.

mod content;
mod dirs;
mod error;
mod watch;

pub use self::content::{read_file, replace_file};
pub use self::dirs::is_same_dir;
pub use self::error::ResolveDirError;
pub use self::watch::watch_file;
