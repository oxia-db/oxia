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

//! The real coordinators of a simulated cluster, and what they are seen to do.
//!
//! [`Coordinators`] runs them, each as a process of its own, on documents that they share. They reach the
//! documents and the data servers through the providers of this module, which are those of a real cluster with
//! two things more: each step is recorded, so that the checks see all of them, and a test can hold one.

mod checks;
mod coordinators;
mod data_servers;
mod documents;
mod loss;
mod record;
mod settled;

pub use self::coordinators::{Coordinators, namespace};
pub use self::loss::Loss;
pub use self::record::{Call, Hold, Method, Step};
pub use self::settled::is_steady;
