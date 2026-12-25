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

//! The tests of the director, with the director of a core that the tests of other
//! modules run on too.

#[cfg(test)]
mod director;
mod fixtures;

pub use self::fixtures::{
    Env, INVALID_NAMESPACE, NAMESPACE, Sd, new_director, simulate, simulate_once,
};
#[cfg(test)]
pub(crate) use self::fixtures::{follow_with_entry, lead};
pub use crate::director::gate::tests::TestShard;
// For the tests of the server, which write the entries of a leader
pub use crate::sm::{apply_log_entry, tests::write_entry};
