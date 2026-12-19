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

/// The unit of a metric, as Go's `Unit`: the exporter adds the units of UCUM
/// that it knows to the name, as `_bytes` for [`BYTES`](Self::BYTES), and
/// nothing for another one, such as `count`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Unit(pub &'static str);

impl Unit {
    /// No unit, for a count: the exporter adds nothing to the name, where it
    /// adds `_ratio` for Go's `Dimensionless`, `1`.
    pub const NONE: Unit = Unit("");
    /// Bytes.
    pub const BYTES: Unit = Unit("By");
    /// Milliseconds.
    pub const MILLISECONDS: Unit = Unit("ms");
}
