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

//! The reads of the clients: a cursor for each. It has a reader of its own, so that whoever has the
//! cursor has all of the read, and ends it by dropping it.

use std::slice;

use oxia_proto::io::oxia::proto::v1::{GetRequestView, GetResponse, ReadRequestView};
use roble::{FileFs, Fs};

use crate::kvstore::GetBuf;
use crate::{DbError, DbReader};

/// The records of the gets of a read, in the order of the gets.
#[derive(Debug)]
pub struct Gets<'request, F: Fs = FileFs> {
    db: DbReader<F>,
    requests: slice::Iter<'request, GetRequestView<'request>>,
    buf: GetBuf,
    /// A get writes every field of it, in the buffers that the gets before it grew (D39).
    response: GetResponse,
}

impl<'request, F: Fs> Gets<'request, F> {
    /// Those of `request`, which `db` reads.
    pub(super) fn new(db: DbReader<F>, request: &'request ReadRequestView<'request>) -> Self {
        Gets {
            db,
            requests: request.gets.iter(),
            buf: GetBuf::new(),
            response: GetResponse::default(),
        }
    }

    /// Reads the record of the next get, or none after the last one.
    ///
    /// # Errors
    ///
    /// Those of the store, and [`DbError::UnsupportedComparison`].
    pub async fn next(&mut self) -> Result<Option<&GetResponse>, DbError> {
        let Some(get) = self.requests.next() else {
            return Ok(None);
        };
        self.db
            .inner
            .get(get, &mut self.buf, &mut self.response)
            .await?;
        Ok(Some(&self.response))
    }
}

#[cfg(test)]
#[path = "../test/db/cursors.rs"]
mod tests;
