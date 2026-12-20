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

//! The notifications of the writes and their tracker, as Go's
//! `notifications_tracker.go`: the notifications that a write records, the
//! batches that a read returns, and the tracker that tells the readers which
//! batches are committed.

mod batches;
mod notifications;
mod tracker;

pub use self::batches::NotificationBatches;
pub use self::notifications::Notifications;
pub(in crate::db::notifications) use self::notifications::{LAST_NOTIFICATION_KEY, offset_of};
pub(in crate::db) use self::notifications::{
    MAX_READ_BATCHES, NOTIFICATIONS_PREFIX, TRIMMED_NOTIFICATIONS_KEY, decode_notification_batch,
    notification_key, read_last_offset,
};
pub use self::tracker::NotificationsReader;
pub(in crate::db) use self::tracker::Tracker;

#[cfg(test)]
pub(in crate::db::notifications) mod tests;
