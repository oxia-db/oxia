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

//! The shards of a data slot, from `shards_director.go`: a [`Director`], which is a
//! [`ShardDirector`](crate::ShardDirector), made from its [`DirectorConfig`].

mod config;
mod director;

pub use self::config::DirectorConfig;
pub use self::director::Director;
pub(crate) use self::director::DirectorMetrics;

// The tests of the director, whose core the tests of other modules run on
#[cfg(any(test, feature = "test-util"))]
pub use self::director::tests;
