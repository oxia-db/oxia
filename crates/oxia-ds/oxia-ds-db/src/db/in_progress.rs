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

//! The reads of the clients that are in progress, and how a database that closes ends them.
//!
//! What a read has of the database, its cursor, lies in a [`Place`] that it shares with the
//! database. The read takes it out for the time that it moves it, and puts it back. A client that
//! stops taking the results stops its read there, as nothing runs it any more, and the database
//! takes the cursor from its place. One that is out is moving, which waits for nothing but the disk:
//! the read drops it as it comes to put it back.

use std::cell::RefCell;
use std::fmt;
use std::rc::Rc;

use roble::Fs;

use super::cursors::{KeyIter, RecordIter};
use crate::{DbError, DbReader};

/// The reads in progress of a database, by what they have of it.
#[derive(Debug)]
pub(super) struct InProgress<F: Fs> {
    pub(super) gets: Rc<Places<DbReader<F>>>,
    pub(super) lists: Rc<Places<KeyIter<F>>>,
    pub(super) scans: Rc<Places<RecordIter<F>>>,
}

impl<F: Fs> Default for InProgress<F> {
    fn default() -> Self {
        InProgress {
            gets: Rc::default(),
            lists: Rc::default(),
            scans: Rc::default(),
        }
    }
}

impl<F: Fs> InProgress<F> {
    /// Ends the reads, and those to come: drops what they have of the database, or has them drop it
    /// once the disk answers.
    pub(super) fn end(&self) {
        self.gets.end();
        self.lists.end();
        self.scans.end();
    }
}

/// The places of the reads that have a cursor of type `C`. The next read takes a place that is free,
/// so that it allocates none (D39).
pub(super) struct Places<C>(RefCell<Table<C>>);

struct Table<C> {
    /// The cursor of each place, unless it is out, or the place is free.
    cursors: Vec<Option<C>>,
    free: Vec<usize>,
    /// Whether the database ended the reads.
    has_ended: bool,
}

impl<C> Default for Places<C> {
    fn default() -> Self {
        Places(RefCell::new(Table {
            cursors: Vec::new(),
            free: Vec::new(),
            has_ended: false,
        }))
    }
}

impl<C> Places<C> {
    /// A place for the read of `cursor`.
    pub(super) fn add(self: &Rc<Self>, cursor: C) -> Place<C> {
        let mut table = self.0.borrow_mut();
        let index = table.free.pop().unwrap_or(table.cursors.len());
        if index == table.cursors.len() {
            table.cursors.push(None);
        }
        drop(table);
        let place = Place {
            places: Rc::clone(self),
            index,
        };
        // A read that comes once they have ended hears so as it moves
        let _ = place.put(cursor);
        place
    }

    fn end(&self) {
        // Dropped out of the borrow
        let _cursors: Vec<_> = {
            let mut table = self.0.borrow_mut();
            table.has_ended = true;
            table.cursors.iter_mut().filter_map(Option::take).collect()
        };
    }
}

impl<C> fmt::Debug for Places<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let table = self.0.borrow();
        f.debug_struct("Places")
            .field("taken", &(table.cursors.len() - table.free.len()))
            .finish_non_exhaustive()
    }
}

/// The place of a read, for as long as it goes on.
#[derive(Debug)]
pub(super) struct Place<C> {
    places: Rc<Places<C>>,
    index: usize,
}

impl<C> Place<C> {
    /// Takes the cursor out, to move it.
    ///
    /// # Errors
    ///
    /// [`DbError::Closed`]: there is none, as the database ended the read, or as the last move
    /// failed, or was dropped before its end.
    pub(super) fn take(&self) -> Result<C, DbError> {
        let cursor = self.places.0.borrow_mut().cursors[self.index].take();
        cursor.ok_or(DbError::Closed)
    }

    /// Puts `cursor` back.
    ///
    /// # Errors
    ///
    /// [`DbError::Closed`]: the database ended the read meanwhile. The cursor is dropped.
    pub(super) fn put(&self, cursor: C) -> Result<(), DbError> {
        let mut table = self.places.0.borrow_mut();
        if table.has_ended {
            return Err(DbError::Closed);
        }
        table.cursors[self.index] = Some(cursor);
        Ok(())
    }
}

impl<C> Drop for Place<C> {
    fn drop(&mut self) {
        let mut table = self.places.0.borrow_mut();
        table.free.push(self.index);
        let cursor = table.cursors[self.index].take();
        // The borrow goes first: the cursor may be the last to have the places
        drop(table);
        drop(cursor);
    }
}

#[cfg(test)]
#[path = "../test/db/in_progress.rs"]
mod tests;
