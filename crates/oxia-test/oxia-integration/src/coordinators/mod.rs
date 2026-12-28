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

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the coordinators whose record it checks come in the next patches"
    )
)]
mod checks;
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the coordinators that call the data servers so come in the next patches"
    )
)]
mod data_servers;
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the coordinators that reach their documents so come in the next patches"
    )
)]
mod documents;
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the coordinators whose steps are recorded come in the next patches"
    )
)]
mod record;

pub use self::record::{Call, Hold, Method, Step};
