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
pub(in crate::notifications) use self::notifications::{LAST_NOTIFICATION_KEY, offset_of};
pub(crate) use self::notifications::{
    MAX_READ_BATCHES, NOTIFICATIONS_PREFIX, TRIMMED_NOTIFICATIONS_KEY, decode_notification_batch,
    notification_key, read_last_offset,
};
pub use self::tracker::NotificationsReader;
pub(crate) use self::tracker::Tracker;

#[cfg(any(test, feature = "test-util"))]
#[allow(
    missing_docs,
    missing_debug_implementations,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::must_use_candidate,
    clippy::return_self_not_must_use,
    clippy::new_without_default
)]
#[cfg_attr(
    not(test),
    allow(dead_code, unused_imports, clippy::all, clippy::pedantic)
)]
#[path = "../../test/notifications/notifications.rs"]
pub mod tests;
