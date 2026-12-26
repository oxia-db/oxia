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

//! The time utilities of the servers, from `common/time`: the backoff of the
//! retries, [`backoff::new_back_off`], and the jitter of the periodic tasks,
//! [`jitter::jitter`].
//!
//! Not ported: the backoff shared between goroutines, which a single-threaded
//! core doesn't need.

pub mod backoff;
pub mod jitter;
mod random;
