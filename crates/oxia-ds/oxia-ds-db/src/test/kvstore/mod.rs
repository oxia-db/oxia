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

//! The tests of the store, one file for each behavior, with their shared
//! fixtures in `fixtures`, whose helpers the tests of other modules use.

#![cfg_attr(target_env = "msvc", allow(dead_code, unused_imports))]

mod dir_fs;
mod fixtures;
mod iterators;
mod kv;
mod range_scan;
mod read_errors;
mod snapshots;
mod stops;
mod write_batch;

pub use self::dir_fs::DirFs;
pub(crate) use self::dir_fs::Stop;
pub use self::fixtures::{FaultFs, Op, TempDir, kv_metric, metric, new_sim_fs};
pub(crate) use self::fixtures::{
    NAMESPACE, NO_INTERNAL_KEYS, Reader, SHOW_INTERNAL_KEYS, cold, collected, files_in,
    finish_install, found, get, new_kv, on_disk, put_all, put_keys, read_snapshot, simulate,
    simulate_on,
};
