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

//! The section `storage` of the configuration.

mod database;
mod notification;
mod storage;
mod wal;

pub use self::database::DatabaseConfig;
pub use self::notification::NotificationConfig;
pub use self::storage::StorageConfig;
pub use self::wal::{DEFAULT_WAL_CACHE_SIZE_BYTES, WalConfig};
