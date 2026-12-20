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

//! The tests of the deferred split filter, one file for each behavior: the
//! reads of a child, its writes, and the steps that delete the records it
//! doesn't keep. Their shared fixtures are in `fixtures`, whose helpers the
//! tests of other modules use.

mod fixtures;
mod reads;
mod steps;
mod writes;

pub(crate) use self::fixtures::{
    apply_split_filter_step, control, partition_key_in, set_left_child_filter, step_request,
};
