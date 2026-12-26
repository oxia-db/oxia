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

//! What the components of the servers are made of, beyond the runtime of their
//! core: the [`Promise`] of a value that another task will give, the [`Watch`] of a value
//! that changes, and the [`Tasks`] of a component, which share a context and end together.
//!
//! A context is a [`CancellationToken`], as Go's `context.Context`: a component
//! gets a child of the context of whoever starts it.

mod promise;
mod tasks;
mod watch;

pub use self::promise::{Broken, Promise, Resolver, promise};
pub use self::tasks::Tasks;
pub use self::watch::{Publisher, Watch, watch};
pub use tokio_util::sync::{CancellationToken, DropGuard};
