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

//! The notifications of the writes, as Go's `notifications_tracker.go` has
//! them: what each write does to the regular keys, which the database writes
//! in the batch of the write, as the notification batch of its log entry, and
//! the tracker of the batches, from which the subscribers read them, and which
//! the trimmer deletes once past their retention.
//!
//! The tracker records Go's metrics of the notifications read.

mod batches;
mod cache;
mod notifications;
mod tracker;
mod trimmer;

pub use self::batches::NotificationBatches;
pub use self::notifications::Notifications;
pub(super) use self::notifications::{
    MAX_READ_BATCHES, NOTIFICATIONS_PREFIX, TRIMMED_NOTIFICATIONS_KEY, decode_notification_batch,
    notification_key, read_last_offset,
};
pub use self::tracker::NotificationsReader;
pub(super) use self::tracker::Tracker;
pub(super) use self::trimmer::NotificationsTrimmer;

use self::notifications::{LAST_NOTIFICATION_KEY, offset_of};

// The tests of `notifications`, whose helpers the tests of other modules use
#[cfg(any(test, feature = "test-util"))]
pub use self::notifications::tests;
