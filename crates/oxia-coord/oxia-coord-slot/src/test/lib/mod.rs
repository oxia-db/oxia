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

//! The slots of coordinators that the tests run whole, on ports of 127.0.0.1, and what the tests of the
//! coordinator share with them.

#![allow(
    clippy::await_holding_lock,
    reason = "each test runs alone on its thread, which may wait for the others with ports"
)]

pub mod fixtures;
#[cfg(test)]
pub(crate) mod gated_provider;
