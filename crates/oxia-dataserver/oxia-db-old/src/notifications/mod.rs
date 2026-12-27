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

//! The notifications of the writes, as Go's `notifications_tracker.go` has them: what each write does
//! to the regular keys.
//!
//! - A write stores its [`Notifications`] with its records, as the batch of its log entry;
//! - the [`Tracker`] tells the readers which batches are committed, caches the latest ones, and
//!   records Go's metrics of those read;
//! - a [`NotificationsReader`] gives them to a subscriber;
//! - the [trimmer](trimming_interval) deletes those past their retention.

mod batches;
mod cache;
mod notifications;
mod reader;
mod tracker;
mod trimmer;

pub use self::batches::NotificationBatches;
pub(super) use self::notifications::{
    MAX_READ_BATCHES, NOTIFICATIONS_PREFIX, Notifications, TRIMMED_NOTIFICATIONS_KEY,
    decode_notification_batch, notification_key, read_last_offset,
};
pub use self::reader::NotificationsReader;
pub(super) use self::tracker::{Cursor, Tracker};
pub(super) use self::trimmer::trimming_interval;

use self::notifications::{LAST_NOTIFICATION_KEY, offset_of};

// The tests of `notifications`, whose helpers the tests of other modules use
#[cfg(any(test, feature = "test-util"))]
pub use self::notifications::tests;
