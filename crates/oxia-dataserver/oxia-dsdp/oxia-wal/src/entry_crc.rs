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

use std::cell::Cell;
use std::rc::Rc;

/// The CRC of the record of an appended entry, which chains after the CRCs
/// of the entries before it, as `AppendAsyncWithPreviousCrc` returns it in
/// Go. The log learns it once the entry is durable: a sync that reaches the
/// entry sets it, and it is never set again.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EntryCrc(Rc<Cell<Option<u32>>>);

impl EntryCrc {
    /// The CRC, once a sync made the entry durable; `None` until then.
    #[must_use]
    pub fn crc(&self) -> Option<u32> {
        self.0.get()
    }

    pub(crate) fn set(&self, crc: u32) {
        self.0.set(Some(crc));
    }
}

impl From<u32> for EntryCrc {
    fn from(crc: u32) -> Self {
        EntryCrc(Rc::new(Cell::new(Some(crc))))
    }
}
